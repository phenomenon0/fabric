//go:build live

package live

import (
	"bytes"
	"context"
	"database/sql"
	"maps"
	"net"
	"os/exec"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/phenomenon0/fabric"
	natsbus "github.com/phenomenon0/fabric/bus/nats"
	fabricv0 "github.com/phenomenon0/fabric/proto/fabric/v0"
)

// archDiskBytesProbe is the -resources value every node in this test is told
// to advertise, verbatim, identically. It sits one register past 2^32
// (4294967296) with a distinctive low half: a naive truncation to 32 bits —
// signed or unsigned, it does not matter which — reads back as exactly
// archDiskBytesWrapped, so a wraparound bug is named on sight in the failure
// message rather than showing up as an unexplained mismatch between nodes.
//
// disk_bytes and vram_bytes are the two quantities BLUEPRINT §17's own prompt
// for this suite names as the risk; vram_bytes needs a GPU node advertising
// it, which this test does not bring up (adapters/probe needs no GPU, and
// coupling this file to llama-swap or mlx would fail it for a reason that has
// nothing to do with architecture). disk_bytes carries the same int64 the
// wire never distinguishes from any other resource key, so it stands in for
// both.
const archDiskBytesProbe int64 = (1 << 32) + 777

// archDiskBytesWrapped is what a 32-bit truncation of archDiskBytesProbe
// reads back as. See archDiskBytesProbe.
const archDiskBytesWrapped = 777

// archCapName is the one capability every node in this test serves.
// probe.echo (adapters/probe) is the fabric's one dependency-free capability
// — no model server, no GPU, nothing to warm up — which is what lets this
// file test the wire contract without also depending on llama-swap or mlx
// being up, unlike R1 and R2's setup.
const archCapName = "probe.echo"

// archULIDAlphabet is Crockford base32, the alphabet a boot id (a ULID) is
// drawn from. Used only to sanity-check that a real boot on three different
// architectures still mints a well-formed id, not to validate the library.
const archULIDAlphabet = "0123456789ABCDEFGHJKMNPQRSTVWXYZ"

// archCapShape is a Capability with every value that is allowed to differ by
// machine stripped out.
//
// Kept: the name, the *set* of attribute keys (not their values — probe.echo's
// "node" attribute is the node's own name and is supposed to differ; keeping
// only the key proves the capability's *identity* still names no host, which
// is Invariant VI's own wording — "capability identity still contains no
// host", per adapters/probe's package doc), Requires (a compile-time constant
// in adapters/probe, not a measurement of the box this happens to run on),
// Idempotent, Risk, SideEffect, TimeoutMs, and Cost's three scalar fields.
//
// Dropped: RequestFp and ReplyFp. They are not here because "the same shape"
// is not the claim for them — "the same 32 bytes" is — so they get their own
// direct bytes.Equal check in TestArchContract instead of being folded into a
// struct comparison that would report a fingerprint mismatch as if it were the
// same kind of finding as a stray attribute key.
type archCapShape struct {
	name             string
	attrKeys         []string
	requires         map[string]int64
	idempotent       bool
	risk, sideEffect string
	timeoutMs        uint32
	costPerCall      int64
	costPerUnit      int64
	costUnit         string
}

// archNormaliseCaps is the honest way to compare two nodes' capability lists:
// it keeps everything §8 and §10 treat as part of the contract and drops
// everything the hardware underneath is allowed to change. Sorted by name so
// two nodes that advertise the same capabilities in a different order (map
// iteration order in fabric.Provide is not specified) still compare equal.
func archNormaliseCaps(caps []*fabricv0.Capability) []archCapShape {
	out := make([]archCapShape, 0, len(caps))
	for _, c := range caps {
		keys := make([]string, 0, len(c.GetAttrs()))
		for k := range c.GetAttrs() {
			keys = append(keys, k)
		}
		slices.Sort(keys)
		out = append(out, archCapShape{
			name:        c.GetName(),
			attrKeys:    keys,
			requires:    c.GetRequires().GetUnits(),
			idempotent:  c.GetIdempotent(),
			risk:        c.GetRisk(),
			sideEffect:  c.GetSideEffect(),
			timeoutMs:   c.GetTimeoutMs(),
			costPerCall: c.GetCost().GetPerCallMicro(),
			costPerUnit: c.GetCost().GetPerUnitMicro(),
			costUnit:    c.GetCost().GetUnit(),
		})
	}
	slices.SortFunc(out, func(a, b archCapShape) int { return strings.Compare(a.name, b.name) })
	return out
}

// archCapByName finds one capability by name in an advert's list. Every
// fingerprint and shape comparison below is keyed on it, because "compare
// caps[0] to caps[0]" would silently start comparing the wrong pair the day a
// node's advert order changes for reasons that have nothing to do with this
// test.
func archCapByName(caps []*fabricv0.Capability, name string) (*fabricv0.Capability, bool) {
	for _, c := range caps {
		if c.GetName() == name {
			return c, true
		}
	}
	return nil, false
}

// archFleet is the three-node fleet this test drives: omen (linux/amd64,
// local), depths-mac (darwin/arm64) and pi (linux/arm64) — the exact three
// GOOS/GOARCH pairs this repo cross-compiles fabric-worker for (build() in
// two_node_test.go already parameterises GOOS/GOARCH; there is no third
// target to add).
//
// It embeds *fleet the same way quad does in four_node_test.go: the ledger
// reader, the cross-compiler and omen's local worker are the same code
// against the same coordinator, and a second copy of any of it would be a
// second opinion about what the ledger means.
//
// No fedora-1: it is also linux/amd64, and this file's whole claim is about
// the boundary *between* architectures. A second machine that shares omen's
// GOOS/GOARCH would only pad the setup and the drain budget without adding a
// fourth point on the axis this test measures.
type archFleet struct {
	*fleet
	pi Host
}

// TestArchContract asks whether the same worker binary, cross-compiled for
// three real architectures and run on three real machines, ever disagrees
// with itself about what is on the wire.
//
// Every other live test in this package assumes the fleet is heterogeneous in
// hardware and homogeneous in contract — R2's spread test can say "the Pi
// filled to exactly its own cpu_milli" only because a cpu_milli on the Pi
// means the same thing it means on omen. This file is the one test that
// checks that assumption instead of relying on it, and it needs real hardware
// to do it: a single-arch CI run compiles cross-target binaries fine (this
// file also proves that, locally, before touching the fleet) but can only
// ever execute one of the three, so an amd64-only CI has no way to observe
// whether a value it produced would still be that value on the arm64 board
// that never ran.
//
// The sharpest instance of this is BLUEPRINT §10's own fingerprint algorithm:
// step 6 is annotated "fp = blake3-256(the concatenation) # github.com/zeebo/blake3
// — has NEON", flagging that the hash this repo trusts for schema identity
// might take an ARM-specific path distinct from its x86 one. Reading the
// pinned dependency itself (go.sum: github.com/zeebo/blake3 v0.2.4) shows the
// actual split is not NEON-vs-AVX2: internal/consts/cpu.go gates HasAVX2 and
// HasSSE41 behind a runtime x86 CPUID read (github.com/klauspost/cpuid/v2),
// which is false on both of this fleet's arm64 machines, and grepping the
// whole module for "arm64"/"neon"/"GOARCH" turns up nothing — there is no ARM
// asm in this version at all. What actually runs on depths-mac and the Pi is
// internal/alg/{compress,hash}_pure, the portable Go fallback, while omen
// takes the hand-written SSE4.1/AVX2 path. That is a *sharper* risk than the
// one the comment names, not a smaller one: two independently written
// implementations of the same algorithm, rather than one hand-tuned
// instruction set standing in for another, are exactly the kind of pair a
// hash function's own spec is the only thing keeping in agreement. §17 row 0
// asks for "fingerprint of Envelope identical across two clean builds", and
// internal/fp/fp_test.go's frozen table already pins that — but on whatever
// one architecture built and ran the test binary, which for every build so
// far has meant the same SIMD path checking itself. This test is the first
// thing that ever asks the pure-Go path to agree with it, twice, on two
// different operating systems.
//
// This is the tripwire: if a future dependency bump, build flag, or
// GOARCH-conditional code path ever makes request_fp or reply_fp differ by
// architecture, §8's placement filter starts silently rejecting every
// cross-architecture worker for a capability with SCHEMA_MISMATCH — a fleet
// that looks unavailable rather than broken, and invisible on the
// single-architecture CI that built the binary being placed.
func TestArchContract(t *testing.T) {
	fl := setupArch(t)

	// Ground truth first. An Advert carries no arch field at all — by design,
	// per adapters/probe's own doc comment: "The arch is on the *reply* and
	// not on the advert... nothing filters or scores on it, so on the advert
	// it would ride every worker's 5 s heartbeat to be read nowhere." So the
	// only way to prove these are three genuinely different architectures,
	// and not one binary answering to three -node flags, is to ask each one
	// directly and read runtime.GOOS+"/"+runtime.GOARCH back off the reply.
	for _, node := range []string{"omen", "depths-mac", piNode} {
		rep, err := fabric.Do[*fabricv0.ProbeReply](context.Background(), fl.f, archCapName,
			&fabricv0.ProbeRequest{Text: "arch-contract"}, fabric.Prefer(node), fabric.Timeout(5*time.Second))
		if err != nil {
			t.Fatalf("%s pinned to %s: %v", archCapName, node, err)
		}
		if rep.GetNode() != node {
			t.Fatalf("%s pinned to %s answered claiming node %q", archCapName, node, rep.GetNode())
		}
		if want := arches[node]; rep.GetArch() != want {
			t.Fatalf("%s pinned to %s reports arch %q, want %q: this run is not exercising the "+
				"three real architectures it claims to", archCapName, node, rep.GetArch(), want)
		}
		t.Logf("arch-contract: %s confirmed running %s", node, rep.GetArch())
	}

	// Every node's advert, read from the ledger — never assumed, for the same
	// reason advertised() and awaitProbe() read it rather than trust the
	// command line: the claim under test is what the coordinator actually
	// recorded, not what this file asked a worker to say.
	ads := map[string]*fabricv0.Advert{}
	logs := map[string]func() string{
		"omen":       fl.omenWorkerLog,
		"depths-mac": func() string { return fl.mac.Log(t) },
		piNode:       func() string { return fl.pi.Log(t) },
	}
	for _, node := range []string{"omen", "depths-mac", piNode} {
		ads[node] = archAwaitAdvert(t, fl.fleet, node, 15*time.Second, logs[node])
	}

	// 1. Worker identity forms identically regardless of architecture.
	//
	// §5.2 / the "Enrollment covers a node's every boot" commit: worker_id is
	// "<node>.<boot_id>", a dot and not a slash, chosen specifically so a NATS
	// wildcard "<node>.*" matches every boot of a node. workerNode() (defined
	// once, in workerid_test.go, and reused here rather than re-split) cuts at
	// the LAST dot rather than the first because a node name may itself contain
	// dots (this fleet's Mac answers "Depths-Mac-Studio.local"); a boot id
	// never does, because it is a ULID. None of that is dependent on the
	// worker's own architecture — os.Hostname, ULID generation and string
	// splitting are not places an ARM/x86 or Linux/Darwin difference has
	// anywhere to hide — and this loop is the check that it, in fact, is not.
	for node, ad := range ads {
		if got := workerNode(ad.GetWorkerId()); got != node {
			t.Errorf("%s's advert has worker_id %q, whose node half is %q: the dot-splitting "+
				"convention behaves differently on this architecture", node, ad.GetWorkerId(), got)
		}
		if want := node + "." + ad.GetBootId(); ad.GetWorkerId() != want {
			t.Errorf("%s's advert has worker_id %q, want %q (node + \".\" + boot_id)", node, ad.GetWorkerId(), want)
		}
		boot := ad.GetBootId()
		if len(boot) != 26 || strings.Trim(boot, archULIDAlphabet) != "" {
			t.Errorf("%s's boot_id %q is not a 26-character Crockford-base32 ULID: a real boot on "+
				"this architecture minted something the rest of the fleet cannot rely on as one",
				node, boot)
		}
	}

	// 2. Capability shape is identical; only measured values differ.
	//
	// omen is the reference and depths-mac/pi are compared against it — two
	// comparisons rather than three pairwise ones, which is sufficient by
	// transitivity for the byte- and value-equality checks below (a == b and
	// a == c implies b == c) and is the same economy R2's latency sub-test
	// takes by naming one link at a time rather than every pair.
	refCap, ok := archCapByName(ads["omen"].GetCaps(), archCapName)
	if !ok {
		t.Fatalf("omen's advert carries no %s capability at all", archCapName)
	}
	refShape := archNormaliseCaps(ads["omen"].GetCaps())
	t.Logf("arch-contract: omen (reference) advertises %d capabilit(y/ies): %+v", len(refShape), refShape)

	for _, node := range []string{"depths-mac", piNode} {
		cap, ok := archCapByName(ads[node].GetCaps(), archCapName)
		if !ok {
			t.Fatalf("%s's advert carries no %s capability, though omen's does", node, archCapName)
		}

		gotShape := archNormaliseCaps(ads[node].GetCaps())
		if len(gotShape) != len(refShape) {
			t.Errorf("omen advertises %d capabilities, %s advertises %d: the fleet's contract is "+
				"not the same shape on every architecture", len(refShape), node, len(gotShape))
		} else {
			for i, want := range refShape {
				got := gotShape[i]
				if want.name != got.name {
					t.Errorf("capability %d: omen calls it %q, %s calls it %q", i, want.name, node, got.name)
					continue
				}
				if !slices.Equal(want.attrKeys, got.attrKeys) {
					t.Errorf("%s's %q advertises attribute keys %v, omen's advertises %v: a capability's "+
						"*identity* (its attrs' key set) must not depend on the machine, even though the "+
						"values inside those keys legitimately do (Invariant VI)",
						node, want.name, got.attrKeys, want.attrKeys)
				}
				if !maps.Equal(want.requires, got.requires) {
					t.Errorf("%s's %q requires %v, omen's requires %v: Requires is a compile-time "+
						"constant in adapters/probe (cpuMilli=1000), not a measurement of the box, so it "+
						"must be identical everywhere", node, want.name, got.requires, want.requires)
				}
				if want.idempotent != got.idempotent || want.risk != got.risk ||
					want.sideEffect != got.sideEffect || want.timeoutMs != got.timeoutMs {
					t.Errorf("%s's %q is {idempotent:%v risk:%q side_effect:%q timeout_ms:%d}, "+
						"omen's is {idempotent:%v risk:%q side_effect:%q timeout_ms:%d}: these are all "+
						"declared in adapters/probe.Register and must not vary by architecture",
						node, want.name, got.idempotent, got.risk, got.sideEffect, got.timeoutMs,
						want.idempotent, want.risk, want.sideEffect, want.timeoutMs)
				}
				if want.costPerCall != got.costPerCall || want.costPerUnit != got.costPerUnit || want.costUnit != got.costUnit {
					t.Errorf("%s's %q costs {%d/%d %q}, omen's costs {%d/%d %q}",
						node, want.name, got.costPerCall, got.costPerUnit, got.costUnit,
						want.costPerCall, want.costPerUnit, want.costUnit)
				}
			}
		}

		// The sharpest check in this file: request_fp/reply_fp byte equality.
		// See TestArchContract's own doc comment for why blake3's amd64-SIMD-
		// vs-pure-Go split makes this the one place a genuine architecture
		// leak is most likely to hide, and why no CI running on a single
		// architecture could ever have caught it.
		if !bytes.Equal(cap.GetRequestFp(), refCap.GetRequestFp()) {
			t.Errorf("%s's %s request_fp is %x, omen's is %x: internal/fp/fp.go claims fingerprints "+
				"are \"stable across builds and machines\" — this is that claim, checked against a "+
				"second real CPU architecture rather than assumed. A mismatch here means §8's placement "+
				"filter will reject this node for every caller of %s with SCHEMA_MISMATCH, on a fleet "+
				"where nothing about the schema actually changed",
				node, archCapName, cap.GetRequestFp(), refCap.GetRequestFp(), archCapName)
		}
		if !bytes.Equal(cap.GetReplyFp(), refCap.GetReplyFp()) {
			t.Errorf("%s's %s reply_fp is %x, omen's is %x (see request_fp's message above for why "+
				"this is the sharpest check in this file)",
				node, archCapName, cap.GetReplyFp(), refCap.GetReplyFp())
		}
		t.Logf("arch-contract: %s %s request_fp=%x reply_fp=%x", node, archCapName, cap.GetRequestFp(), cap.GetReplyFp())
	}
	t.Logf("arch-contract: omen (reference) %s request_fp=%x reply_fp=%x", archCapName, refCap.GetRequestFp(), refCap.GetReplyFp())

	// 3. Numeric resources round-trip identically: no 32/64-bit truncation, no
	// endianness leak, no unsigned wraparound on the Pi.
	//
	// Every node here was started with the identical "-resources
	// disk_bytes=..." flag (see setupArch and archDiskBytesProbe's own doc),
	// so this is not a cross-node comparison but a check against a known
	// constant: parseResources (cmd/fabric-worker/main.go) is a plain
	// strconv.ParseInt into an int64, the wire type is int64 throughout
	// (worker.proto's Resources.units), and Go's int on arm64 is 64-bit even
	// on the Pi's kernel — so this is a regression tripwire on the type
	// system's own guarantee, not a currently-suspected bug, and this file
	// says so rather than implying otherwise.
	//
	// cpu_milli is the deliberate contrast: it is *not* asserted equal across
	// nodes, because runtime.NumCPU()*1000 is a true measurement of the box
	// (§10.5's argument for the mismatched-attribute case does not apply
	// here; this is Resources.Free/Total's whole reason for existing) and a
	// test that demanded three different core counts come out equal would be
	// flaky by construction, not a check of anything real.
	for node, ad := range ads {
		total := ad.GetTotal().GetUnits()
		disk := total["disk_bytes"]
		switch disk {
		case archDiskBytesProbe:
			// round-tripped correctly
		case archDiskBytesWrapped:
			t.Errorf("%s's advert carries disk_bytes=%d, which is exactly what a 32-bit truncation "+
				"of the injected %d would read back as: this architecture silently wrapped a resource "+
				"quantity", node, disk, archDiskBytesProbe)
		default:
			t.Errorf("%s's advert carries disk_bytes=%d, want the injected %d unchanged",
				node, disk, archDiskBytesProbe)
		}
		cpu := total["cpu_milli"]
		if cpu <= 0 {
			t.Errorf("%s advertises cpu_milli=%d, so it can hold no work of any kind", node, cpu)
		}
		t.Logf("arch-contract: %s total={cpu_milli:%d disk_bytes:%d} (cpu_milli legitimately differs "+
			"per core count; disk_bytes must match the injected %d exactly)", node, cpu, disk, archDiskBytesProbe)
	}
}

// archAwaitAdvert polls the ledger for a node's advert until it carries
// archCapName. The same pattern advertised() and awaitProbe() use elsewhere in
// this package — poll fl.advert() (the one shared ledger reader; see its own
// doc comment for why there is only one) against until()'s deadline — with its
// own wait condition: probe.echo has no "loaded" concept the way llm.generate
// does, so "the capability is present at all" is the whole thing to wait for.
func archAwaitAdvert(t *testing.T, fl *fleet, node string, budget time.Duration, logs func() string) *fabricv0.Advert {
	t.Helper()
	deadline := until(t, budget)
	for {
		if ad, ok := fl.advert(t, node); ok {
			if _, has := archCapByName(ad.GetCaps(), archCapName); has {
				return ad
			}
		}
		if time.Now().After(deadline) {
			t.Fatalf("%s never advertised %s within %s; its worker log:\n%s", node, archCapName, budget, logs())
		}
		time.Sleep(250 * time.Millisecond)
	}
}

// setupArch brings up omen (local), depths-mac and pi, each cross-compiled for
// its own GOOS/GOARCH and serving only the probe adapter. Structurally this
// mirrors setup() and setup4(): same preflights, same embedded NATS and
// fabric.Open, same cleanup ordering. It does not call setup() or setup4()
// directly — four_node_test.go's setup4 does not call setup() either, for the
// same reason: each brings up a different set of nodes with different
// preconditions, and threading one through the other would make the shared
// part harder to read than duplicating the dozen lines of coordinator
// boilerplate that never changes.
//
// No llama-swap or mlx preflight, unlike setup()/setup4(): every node here
// serves only adapters/probe, which needs no model server. This file's claim
// is about the wire contract, not inference, and coupling it to a warm model
// would fail it for a reason that has nothing to do with architecture.
func setupArch(t *testing.T) *archFleet {
	t.Helper()
	dir := t.TempDir()
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)

	if ln, err := net.Listen("tcp", "0.0.0.0:"+strconv.Itoa(coordPort)); err != nil {
		out, _ := exec.Command("ss", "-ltnp").CombinedOutput()
		t.Fatalf("port %d is not free on omen, so this test's coordinator cannot listen: %v\nss -ltnp:\n%s", coordPort, err, out)
	} else {
		ln.Close()
	}
	omenPat := bracket(localBin("linux", "amd64"))
	if out, _ := exec.Command("pgrep", "-fl", omenPat).CombinedOutput(); strings.TrimSpace(string(out)) != "" {
		t.Fatalf("omen already runs a %s this suite did not start, and it will answer for "+
			"node omen in this run:\n%s\nstop it first: pkill -f %s",
			localBin("linux", "amd64"), out, localBin("linux", "amd64"))
	}
	mac := Host{Addr: macAddr}
	pi := Host{Addr: piAddr}
	for _, h := range []Host{mac, pi} {
		h.MustIdle(t)
	}

	omenBin := build(t, "linux", "amd64", filepath.Join(dir, localBin("linux", "amd64")))
	macBin := build(t, "darwin", "arm64", filepath.Join(dir, localBin("darwin", "arm64")))
	piBin := build(t, "linux", "arm64", filepath.Join(dir, localBin("linux", "arm64")))

	b, err := natsbus.Open(ctx, natsbus.Config{
		Cell: liveCell, Host: "0.0.0.0", Port: coordPort,
		StoreDir: filepath.Join(dir, "jetstream"),
	})
	if err != nil {
		t.Fatalf("embedded NATS on 0.0.0.0:%d: %v", coordPort, err)
	}
	dbPath := filepath.Join(dir, "fabric.db")
	f, err := fabric.Open(ctx, fabric.Config{
		Node: "fabricd-live", Cell: liveCell, Store: dbPath,
		Objects: filepath.Join(dir, "objects"), Bus: b,
	})
	if err != nil {
		b.Close()
		t.Fatalf("fabric.Open (coordinator): %v", err)
	}
	t.Cleanup(func() { f.Close(); b.Close() })

	db, err := sql.Open("sqlite", "file:"+dbPath+"?mode=ro&_pragma=busy_timeout(5000)")
	if err != nil {
		t.Fatalf("opening the ledger read-only: %v", err)
	}
	t.Cleanup(func() { db.Close() })

	fl := &archFleet{
		fleet: &fleet{f: f, db: db, mac: mac, omenLog: filepath.Join(dir, "omen-worker.log")},
		pi:    pi,
	}

	t.Cleanup(func() {
		out, _ := exec.Command("pgrep", "-fl", omenPat).CombinedOutput()
		if strings.TrimSpace(string(out)) != "" {
			t.Errorf("omen still runs a worker this suite started:\n%s", out)
		}
	})

	// The same "-resources disk_bytes=..." string, byte for byte, on all
	// three nodes: see archDiskBytesProbe's doc comment for why a shared flag
	// rather than three independently-typed ones is the point.
	res := "disk_bytes=" + strconv.FormatInt(archDiskBytesProbe, 10)

	startLocal(t, omenBin, fl.omenLog,
		"-nats", coordURL(omenAddr), "-cell", liveCell, "-node", "omen",
		"-adapters", "probe", "-resources", res)

	mac.Send(t, macBin)
	t.Cleanup(func() { mac.Stop(t); mac.Idle(t); mac.Purge(t) })
	mac.Start(t,
		"-nats", coordURL(omenAddr), "-cell", liveCell, "-node", "depths-mac",
		"-adapters", "probe", "-resources", res)

	pi.Send(t, piBin)
	t.Cleanup(func() { pi.Stop(t); pi.Idle(t); pi.Purge(t) })
	pi.Start(t,
		"-nats", piNats, "-cell", liveCell, "-node", piNode,
		"-adapters", "probe", "-resources", res)

	return fl
}
