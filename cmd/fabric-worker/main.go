// Command fabric-worker runs one node's worker (BLUEPRINT §6): it dials the
// coordinator's bus, advertises what it can do, and serves assignments until
// it is stopped.
//
// It owns nothing. The ledger is fabricd's; this process holds only leases and
// the resource ledger for what it is actually running (Invariant II), so
// killing it loses at most the work in flight and the coordinator reaps that
// on its own clock.
package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"runtime"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/phenomenon0/agentd/facade"
	"github.com/phenomenon0/fabric"
	agentdadapter "github.com/phenomenon0/fabric/adapters/agentd"
	"github.com/phenomenon0/fabric/adapters/halgw"
	"github.com/phenomenon0/fabric/adapters/llamaswap"
	"github.com/phenomenon0/fabric/adapters/openai"
	"github.com/phenomenon0/fabric/adapters/probe"
	resourceadapter "github.com/phenomenon0/fabric/adapters/resourcebroker"
	natsbus "github.com/phenomenon0/fabric/bus/nats"
	"github.com/phenomenon0/fabric/resourcebroker"
	"github.com/phenomenon0/fabric/resourcebroker/evidence"
)

// opts is what the adapters read off the command line. It is a struct rather
// than a closure over the flag pointers so pick's registry stays a plain map
// that a test can drive without parsing flags.
type opts struct {
	swapURL         string
	swapConf        string
	swapDevice      string
	oaiURL          string
	oaiName         string
	oaiVRAM         int64
	oaiLocality     string
	oaiCostURL      string
	oaiKey          string
	oaiModels       []string
	agentWS         string
	agentLLM        string
	agentMod        string
	agentMax        int
	halgwURL        string
	halgwToken      string
	halgwAttrs      string
	resourceDevices string
	resourceBroker  *resourcebroker.Broker
	// gwCfg is the -gateway.* request and gw the installed composition (nil
	// unless a gateway composition was requested).
	gwCfg workerGatewayConfig
	gw    *workerGateway
	// evCfg is the -evidence-* request and evidence the constructed engine
	// (nil unless an evidence composition was requested). Evidence, when
	// installed, rides the llamaswap provider-outcome recorder.
	evCfg    workerEvidenceConfig
	evidence *evidence.Store
}

// adapter is one entry of the registry: what it serves, and how it registers.
//
// serves is declared rather than discovered because the clash it guards against
// happens at Register time and is invisible afterwards: worker.RegisterAll
// replaces every capability of a name AND its handler, so a worker started with
// two llm.generate adapters advertises only the second one's models and routes
// every call to the second one's backend — and each adapter's own residency
// ticker republishes, so the advert and the handler flap between the two
// backends every few seconds. §6's advert is a statement about this node, and a
// node cannot serve one capability name from two servers.
type adapter struct {
	serves   []string
	register func(context.Context, *fabric.Fabric, opts) error
}

// adapters is the registry -adapters names. An adapter registers itself
// against the Fabric; it is not a cap+handler pair, because §8.2's llama-swap
// adapter advertises one capability per model and republishes the set on a
// residency ticker — a shape a single (cap, handler) tuple cannot hold.
//
// ponytail: four entries. §11's others (comfy, shell, fleet) are separate
// packages that will register the same way; an empty registry with a plugin
// loader would be scaffolding for code nobody has written.
var adapters = map[string]adapter{
	// probe is every node's smoke capability (§15): it needs no backend, so it
	// composes with whichever real adapter a node runs. It replaced an inline
	// `echo` entry that it was a strict superset of — probe.echo reserves a
	// real core instead of a token 100 milli, holds it for sleep_ms, names the
	// node that ran it, is classified read_only/idempotent and has a frozen
	// wire in proto/fabric/v0 — and two spellings of "the capability every node
	// serves" is two places for the next change to land.
	"probe": {serves: []string{"probe.echo"}, register: func(_ context.Context, f *fabric.Fabric, _ opts) error {
		return probe.Register(f)
	}},
	"llamaswap": {serves: []string{"llm.generate"}, register: func(ctx context.Context, f *fabric.Fabric, o opts) error {
		return llamaswap.Register(ctx, f, llamaswap.Config{
			URL: o.swapURL, ConfigPath: o.swapConf, Broker: o.resourceBroker, Device: o.swapDevice,
			Evidence: o.evidence,
		})
	}},
	"openai": {serves: []string{"llm.generate"}, register: func(ctx context.Context, f *fabric.Fabric, o opts) error {
		return openai.Register(ctx, f, openai.Config{URL: o.oaiURL, Server: o.oaiName, VRAM: o.oaiVRAM,
			Locality: o.oaiLocality, CostURL: o.oaiCostURL,
			APIKey: o.oaiKey, Models: o.oaiModels})
	}},
	// agentd is §17 row 5: one agent.run task IS one agentd run, and the run's
	// journal IS the task's ledger. Until this entry existed the adapter was
	// reachable only from its own tests and from an in-process harness, which
	// is to say `agent.run` was a capability no deployed worker could serve.
	"agentd": {serves: []string{"agent.run"}, register: func(ctx context.Context, f *fabric.Fabric, o opts) error {
		// Fatal rather than defaulted: filepath.Abs("") is the process's
		// working directory, so an empty root does not fail, it silently jails
		// an LLM's bash and write_file to wherever systemd happened to start
		// this worker. There is no safe guess for "which directory may this
		// run edit".
		if o.agentWS == "" {
			return fmt.Errorf("-agentd.workspace is required (the root a run's file tools are jailed to)")
		}
		if o.agentMod == "" {
			return fmt.Errorf("-agentd.model is required (the llm.generate placement constraint)")
		}
		if o.agentLLM != "" {
			slog.Warn("fabric-worker: -agentd.llm-base is deprecated and ignored; agent.run delegates llm.generate")
		}
		// Deliberately no LLMAPIKey / VaultDB / VaultWrapKey. The vault is
		// reached through a second pool over the coordinator's SQLite file,
		// which a worker on another host cannot open (the bus secrets lane
		// does not exist yet — adapters/agentd/agentd.go's Config). A keyed
		// run already fails closed there; wiring a flag that works only when
		// the worker happens to be co-located with the coordinator would make
		// that failure depend on topology instead of on configuration.
		return agentdadapter.Register(ctx, f, agentdadapter.Config{
			WorkspaceRoot: o.agentWS,
			LLMModel:      o.agentMod,
			MaxSteps:      o.agentMax,
			// Builtins captures the workspace root in its file tools. The
			// adapter invokes this factory only after it has created this run's
			// private durable child of agentWS, never against agentWS itself.
			ToolFactory: facade.Builtins,
		})
	}},
	// halgw is §15's fleet, and it is three capability names rather than forty
	// verbs because §14's approval gate is evaluated per capability NAME: one
	// device.call would put time.now behind the same human as system.reboot,
	// and one name per verb would put ~90 entries on every heartbeat. The
	// gateway keeps the transports, the pool and the at-most-once rule; this
	// entry is only what makes those three names something a deployed worker
	// can serve instead of a package that its own tests import.
	//
	// An unreachable fleet is deliberately not an error: Register warns and
	// provides nothing, so `-adapters halgw` alone on a night when the pads are
	// off the network comes up healthy advertising nothing at all. Pair it with
	// probe on any node that has to stay visible through that.
	"halgw": {serves: []string{halgw.CapQuery, halgw.CapCommand, halgw.CapAdmin},
		register: func(ctx context.Context, f *fabric.Fabric, o opts) error {
			attrs, err := halgwAttrs(o.halgwAttrs)
			if err != nil {
				return err
			}
			cfg := halgw.Config{
				URL: o.halgwURL, Token: o.halgwToken, Attrs: attrs,
			}
			if o.gw != nil {
				cfg.Authority = o.gw.Authority
				cfg.EnforcerID = o.gw.EnforcerID
				cfg.Ledger = o.gw.LedgerDir
				cfg.LedgerIdentity = o.gw.LedgerIdentity
				cfg.Registry = o.gw.Registry
				cfg.Roster = o.gw.Roster
				cfg.Sessions = o.gw.Sessions
			}
			return halgw.Register(ctx, f, cfg)
		}},
	// resourcebroker is one host-local residency ledger. It has one command
	// name because its operations share one broker instance and must observe a
	// single serialized view of each device's byte capacity.
	"resourcebroker": {serves: []string{resourceadapter.Cap}, register: func(_ context.Context, f *fabric.Fabric, o opts) error {
		return resourceadapter.Register(f, o.resourceBroker)
	}},
}

// halgwAttrs reads the operator-authored file named by -halgw.attrs:
// {"ipad-e": {"bias.media": "-533ms"}}, keyed by node or endpoint. It is its
// own file and not ipad-lab's fleet.json on purpose — that one carries tokens,
// is 0600 and is gitignored against a live remote, and a flag that accepted it
// would invite a copy of it into a config directory that is none of those.
func halgwAttrs(path string) (map[string]map[string]string, error) {
	if path == "" {
		return nil, nil
	}
	b, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	var out map[string]map[string]string
	if err := json.Unmarshal(b, &out); err != nil {
		return nil, fmt.Errorf("-halgw.attrs %s: %w", path, err)
	}
	return out, nil
}

// pick resolves the -adapters list to registry names, in the order given. A
// name that is not in the registry is fatal, and so is a list that resolves to
// nothing: a worker with no capabilities comes up, heartbeats, and is never
// placed on, so the operator who fat-fingered the flag sees a healthy process
// serving nothing rather than an error. §6's advert is the contract, and an
// empty one is not a worker.
func pick(names string) ([]string, error) {
	var out []string
	by := map[string]string{} // capability name -> the adapter that claimed it
	for _, name := range strings.Split(names, ",") {
		name = strings.TrimSpace(name)
		if name == "" {
			continue
		}
		a, ok := adapters[name]
		if !ok {
			return nil, fmt.Errorf("unknown adapter %q", name)
		}
		for _, cap := range a.serves {
			if first, dup := by[cap]; dup {
				return nil, fmt.Errorf("adapters %s and %s both provide %s; one worker can serve only "+
					"one backend per capability, so the second registration would replace the first's "+
					"models and its handler", first, name, cap)
			}
			by[cap] = name
		}
		out = append(out, name)
	}
	if len(out) == 0 {
		return nil, fmt.Errorf("no adapters in %q; this worker would advertise nothing and never be placed on", names)
	}
	return out, nil
}

// splitList is -openai.models. strings.Split on "" yields [""], which would be
// an allowlist matching a model literally named the empty string — i.e. every
// model filtered out — so empty has to become nil, not a one-element slice.
func splitList(s string) []string {
	if strings.TrimSpace(s) == "" {
		return nil
	}
	out := strings.Split(s, ",")
	for i := range out {
		out[i] = strings.TrimSpace(out[i])
	}
	return out
}

// vramBytes reads -openai.vram through -resources' parser, because it is the
// same quantity: a knob that took 16GiB in one flag and raw bytes in its
// sibling is a 16-byte reservation at best and a 1.6 GiB over-book at worst.
// Empty is 0 = unknown, which §15's mlx row (unified memory) relies on.
func vramBytes(s string) (int64, error) {
	if s == "" {
		return 0, nil
	}
	r, err := fabric.ParseResources("vram_bytes=" + s)
	if err != nil {
		return 0, fmt.Errorf("-openai.vram: %w", err)
	}
	return r["vram_bytes"], nil
}

// checkVRAM refuses a per-call reservation this node has not declared capacity
// for. §8's filter is Fits(total-reserved, need), so it refuses every task
// whenever need exceeds total — a missing vram_bytes is only the loudest case of
// that, and `-openai.vram 16GiB -resources vram_bytes=8GiB` produces the
// identical symptom: a worker that comes up healthy, heartbeats, advertises its
// models and is never placed on, which looks exactly like a fabric that lost it.
// Both numbers are in the message because the fix is to change one of them.
func checkVRAM(oaiBytes int64, total fabric.Resources) error {
	if oaiBytes > total["vram_bytes"] {
		return fmt.Errorf("-openai.vram reserves %d bytes per call but -resources declares only %d "+
			"vram_bytes, so placement would refuse every llm.generate on this node",
			oaiBytes, total["vram_bytes"])
	}
	return nil
}

func main() {
	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, "fabric-worker:", err)
		os.Exit(1)
	}
}

func run() error {
	host, _ := os.Hostname()
	var (
		url     = flag.String("nats", "nats://127.0.0.1:4222", "coordinator's NATS URL")
		node    = flag.String("node", host, "node name; the worker id is <node>.<boot>")
		cellN   = flag.String("cell", "home", "cell name (§9.2 subject prefix)")
		creds   = flag.String("creds", "", "NATS credentials file (§9.4); empty means no auth")
		names   = flag.String("adapters", "probe", "comma-separated adapters to serve (probe, llamaswap, openai, agentd, halgw, resourcebroker)")
		maxc    = flag.Uint("max-concurrency", 4, "most tasks to run at once")
		resFlag = flag.String("resources", "", "extra capacity, e.g. vram_bytes=24GiB,disk_bytes=200GiB")
		// Off by default, and it has to be: only a handler that calls
		// fabric.ReportProgress can be judged silent, so a fleet-wide default
		// would abort every attempt whose adapter simply never reports.
		stall = flag.Duration("stall-timeout", 0, "give up an attempt whose handler has reported no progress for this long; 0 disables")
		// SIGTERM means stop taking work, not abandon what is running: see
		// worker.Drain. Kept comfortably under systemd's 90 s default
		// TimeoutStopSec, since a drain the supervisor SIGKILLs through is a
		// drain that bought nothing.
		drain      = flag.Duration("drain-timeout", 30*time.Second, "on SIGTERM, wait this long for in-flight attempts before shutting down; 0 shuts down immediately")
		swapURL    = flag.String("llama-swap", "", "llama-swap base URL (default http://127.0.0.1:8080)")
		swapConf   = flag.String("llama-swap-config", "", "llama-swap config.yaml (default ~/.config/llama-swap/config.yaml)")
		swapDevice = flag.String("llama-swap-device", "gpu0", "host.resource device used by this llama-swap instance")
		oaiURL     = flag.String("openai.base", "", "OpenAI-compatible server base URL, e.g. http://127.0.0.1:8090")
		// Empty, not "openai": openai.Register owns the fallback, and a default
		// written in both places is one value with two definitions.
		oaiName = flag.String("openai.server", "", "name that server goes by in the advert's server attr (default \"openai\")")
		// Same spelling as -resources, through the same parser: this is the
		// same quantity, and a knob that took 16GiB in one flag and raw bytes
		// in its sibling is a parse error at best and a 1.6 GiB over-book at
		// worst. Empty means unknown (§15's mlx row runs on unified memory,
		// where there is no separate pool to book).
		oaiVRAM = flag.String("openai.vram", "", "VRAM to reserve per call, e.g. 16GiB; empty = unknown (unified memory)")
		// The variable's NAME, not the key: a key on the command line is in ps
		// output for every user on the box, the same reason -halgw.token
		// prefers a file. Hosted providers (openrouter, cerebras) need this;
		// mlx and vllm on the LAN want no header at all, which is what empty
		// means.
		oaiKeyEnv = flag.String("openai.key-env", "", "environment variable holding the API key, e.g. OPENROUTER_API_KEY; empty sends no Authorization header")
		// Phase 4b: locality is policy ("never egress" filters on it) and the
		// cost URL feeds per-model pricing into the advert. Both optional: a
		// local mlx row sets locality=local and no CostURL; openrouter sets
		// cloud + its catalogue URL. Local hardware stays cost=0 per §8.5.
		oaiLocality = flag.String("openai.locality", "", "local or cloud; what the advert claims about where bytes go (policy hook for §8 filters)")
		oaiCostURL  = flag.String("openai.cost-url", "", "provider catalogue URL serving model -> {\"prompt\": $/1M, \"completion\": $/1M}")
		// Required in practice for a catalogue: openrouter.ai/api/v1 lists 427
		// models and this adapter advertises one capability per model, so
		// without this the advert §6 heartbeats carries all 427.
		oaiModels = flag.String("openai.models", "", "comma-separated models to advertise; empty advertises everything the server lists")
		// No default: see the registry entry. This is the directory an LLM's
		// bash and write_file are confined to, and the wrong guess is not a
		// misconfiguration, it is an escape.
		agentWS = flag.String("agentd.workspace", "", "workspace root a run's file tools are jailed to (required by -adapters agentd)")
		// Retained so old unit files still start. The worker never gives agentd
		// a backend URL: every turn is a scoped llm.generate child task.
		agentLLM = flag.String("agentd.llm-base", "", "deprecated compatibility flag; fabric-worker always delegates llm.generate")
		agentMod = flag.String("agentd.model", "", "model constraint for delegated llm.generate (required by -adapters agentd)")
		// A ceiling, not a target: a RunRequest carrying its own max_steps
		// overrides this per task (adapters/agentd/agentd.go). It exists so a
		// prompt that never converges costs a bounded number of model calls.
		agentMax = flag.Int("agentd.max-steps", 20, "most loop steps one run may take when the request does not say")
		// Loopback, because halgw is: it holds the fleet token and speaks to
		// the pads' unauthenticated ports, so it binds 127.0.0.1 and a worker
		// on another host reaches the fleet through its own gateway, not this
		// one. Invariant VI still holds — the URL says where the door is, the
		// advert's attrs say what is behind it.
		halgwURL = flag.String("halgw.url", "http://127.0.0.1:7476", "halgw base URL")
		// Empty reads ~/.config/fleethub.token, which is where the gateway's
		// own launcher already puts it. Prefer that to passing the value: a
		// token on the command line is in ps output for every user on the box.
		halgwTok  = flag.String("halgw.token", "", "X-Fleet-Token; empty reads ~/.config/fleethub.token")
		halgwAttr = flag.String("halgw.attrs", "", "JSON file of per-endpoint advert attrs, e.g. {\"ipad-e\":{\"bias.media\":\"-533ms\"}}")
		// Gateway composition (-gateway.*) mirrors fabricd's F10 install on the
		// worker: the halgw adapter's effect path enforces grants/ledger/roster
		// only when a composition is installed. dev is the implemented
		// authority mode; store-backed is refused until the store-backed
		// authority adapter lands (wave-9c).
		gwAuthority   = flag.String("gateway-authority", "", "grant authority for the gateway effect path: dev (operator grant directory); store-backed refused until wave-9c")
		gwGrantsDir   = flag.String("gateway-grants-dir", "", "operator/coordinator grant documents (dev authority): grants/<id>.json + revocations/<id>")
		gwLedgerDir   = flag.String("gateway-ledger-dir", "", "durable send ledger directory for the halgw effect path")
		gwLedgerID    = flag.String("gateway-ledger-identity", "", "expected ledger installation identity (empty = self-minted on first open)")
		gwEnforcer    = flag.String("gateway-enforcer", "", "name of this gateway in grants' audience_enforcer_ids (default \"enforcer-halgw\")")
		gwRosterFile  = flag.String("gateway-roster-file", "", "validated static registry roster JSON (DEV feed)")
		gwRegistryDir = flag.String("gateway-registry-dir", "", "persist the registry projection to this directory")
		// Device names are local labels used only by host.resource; each value
		// is a byte capacity parsed with the same binary suffixes as -resources.
		// This stays separate from -resources' aggregate vram_bytes because a
		// caller has to reserve one concrete loader device, not a sum of cards.
		resourceDevices = flag.String("resource.devices", "", "host.resource device capacities, e.g. gpu0=24GiB,gpu1=24GiB (required by resourcebroker/llamaswap unless -resources has vram_bytes)")
		// ---- Phase-7 evidence composition (evidence.go) ----
		// The worker constructs the evidence engine for the llamaswap
		// provider-outcome recorder when configured. -evidence-store and
		// -placement-evidence-activate are refused on the worker (it owns no
		// journal-backed projection and no placement gate — see evidence.go);
		// -evidence-arm-journal is honored for arm-marker persistence.
		evidenceStore = flag.String("evidence-store", "", "refused on the worker: durable evidence needs a journal-backed projection, which only the coordinator's protected store is")
		evidenceArm   = flag.String("evidence-arm-journal", "", "stable path the evidence engine journals arm markers to (worker engine is in-memory; arm persistence is forward-compat)")
		placementAct  = flag.Bool("placement-evidence-activate", false, "refused on the worker: the placement gate lives on the coordinator (fabricd)")
	)
	flag.Parse()
	log := slog.Default()

	chosen, err := pick(*names)
	if err != nil {
		return err
	}
	// ponytail: CPU is the only capacity derived from the machine; everything
	// else comes from -resources. A probe per resource kind is a package of
	// per-vendor code, and the number an operator types is the one they are
	// willing to have booked.
	total := fabric.Resources{"cpu_milli": int64(runtime.NumCPU()) * 1000}
	extra, err := fabric.ParseResources(*resFlag)
	if err != nil {
		return err
	}
	for k, v := range extra {
		total[k] = v
	}

	oaiBytes, err := vramBytes(*oaiVRAM)
	if err != nil {
		return err
	}
	if err := checkVRAM(oaiBytes, total); err != nil {
		return err
	}

	// Exactly one broker is made before any adapter registers. Keeping the
	// pointer in opts is intentional: a model adapter can reserve and reconcile
	// through this very instance rather than maintaining a parallel VRAM view.
	var resourceBroker *resourcebroker.Broker
	for _, name := range chosen {
		if name != "resourcebroker" && name != "llamaswap" {
			continue
		}
		deviceSpec := *resourceDevices
		if deviceSpec == "" && total["vram_bytes"] > 0 {
			deviceSpec = *swapDevice + "=" + strconv.FormatInt(total["vram_bytes"], 10)
		}
		devices, err := fabric.ParseResources(deviceSpec)
		if err != nil {
			return fmt.Errorf("-resource.devices: %w", err)
		}
		resourceBroker, err = resourceadapter.New(resourceadapter.Config{Devices: devices})
		if err != nil {
			return fmt.Errorf("-resource.devices: %w", err)
		}
		break
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	b, err := natsbus.Open(ctx, natsbus.Config{Cell: *cellN, URL: *url, Creds: *creds})
	if err != nil {
		return err
	}
	defer b.Close()

	// No Store: this process is a worker and nothing else, so Open skips the
	// coordinator and the cell lease entirely (§13.1 — there is one coordinator
	// in a cell and it is fabricd's). Going through Open rather than
	// worker.New is what gives the adapters a *fabric.Fabric to register
	// against, and the worker its CAS for §11's spill.
	// Deliberately not ctx: cancelling the fabric ctx cancels every handler
	// ctx with it, so passing the signal context here would make SIGTERM abort
	// in-flight attempts before Drain ever ran. The shutdown path below is what
	// stops this worker, in order — drain, then Close.
	f, err := fabric.Open(context.WithoutCancel(ctx), fabric.Config{
		Node: *node, Cell: *cellN, Bus: b, Resources: total,
		MaxConcurrency: int(*maxc), StallTimeout: *stall, Log: log,
	})
	if err != nil {
		return err
	}
	defer f.Close()

	o := opts{swapURL: *swapURL, swapConf: *swapConf, swapDevice: *swapDevice,
		oaiURL: *oaiURL, oaiName: *oaiName, oaiVRAM: oaiBytes,
		oaiKey: os.Getenv(*oaiKeyEnv), oaiModels: splitList(*oaiModels),
		oaiLocality: *oaiLocality, oaiCostURL: *oaiCostURL,
		agentWS: *agentWS, agentLLM: *agentLLM, agentMod: *agentMod, agentMax: *agentMax,
		halgwURL: *halgwURL, halgwToken: *halgwTok, halgwAttrs: *halgwAttr,
		gwCfg: workerGatewayConfig{AuthorityMode: *gwAuthority, GrantsDir: *gwGrantsDir,
			LedgerDir: *gwLedgerDir, LedgerIdentity: *gwLedgerID, EnforcerID: *gwEnforcer,
			RosterFile: *gwRosterFile, RegistryDir: *gwRegistryDir},
		evCfg: workerEvidenceConfig{Store: *evidenceStore, ArmJournal: *evidenceArm, Activate: *placementAct}}
	o.resourceDevices = *resourceDevices
	o.resourceBroker = resourceBroker
	if o.gwCfg.Enabled() {
		hasGatewayAdapter := false
		for _, name := range chosen {
			if name == "halgw" {
				hasGatewayAdapter = true
				break
			}
		}
		if !hasGatewayAdapter {
			return fmt.Errorf("-gateway.* options require -adapters halgw: the composition only enforces the halgw effect path")
		}
		gw, err := composeWorkerGateway(ctx, o.gwCfg, log)
		if err != nil {
			return fmt.Errorf("gateway composition: %w", err)
		}
		o.gw = gw
	}
	if o.evCfg.Enabled() {
		// The evidence engine's only consumer on this process is the llamaswap
		// provider-outcome recorder; an engine nobody records into is a
		// heartbeat nobody asked for.
		hasLLM := false
		for _, name := range chosen {
			if name == "llamaswap" {
				hasLLM = true
				break
			}
		}
		if !hasLLM {
			return fmt.Errorf("-evidence.* options require -adapters llamaswap: the evidence engine feeds the llamaswap provider-outcome recorder")
		}
		ev, err := composeWorkerEvidence(o.evCfg)
		if err != nil {
			return fmt.Errorf("evidence composition: %w", err)
		}
		o.evidence = ev
	}
	for _, name := range chosen {
		if err := adapters[name].register(ctx, f, o); err != nil {
			return fmt.Errorf("adapter %s: %w", name, err)
		}
	}

	log.Info("fabric-worker: serving", "node", *node, "url", *url,
		"adapters", strings.Join(chosen, ","), "resources", total)
	<-ctx.Done()
	if *drain > 0 {
		log.Info("fabric-worker: draining", "timeout", drain.String())
		// Not the signal ctx: it is already cancelled, and the drain has to
		// outlive the signal that asked for it.
		dctx, cancel := context.WithTimeout(context.Background(), *drain)
		if err := f.Drain(dctx); err != nil {
			log.Warn("fabric-worker: drain did not finish; in-flight attempts will be reaped", "err", err)
		}
		cancel()
	}
	log.Info("fabric-worker: stopping")
	return nil
}
