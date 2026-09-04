// Command fabric is the operator's window onto a running cell.
//
// It speaks two ways, because the fabric has two surfaces and they are not the
// same one. `workers` reads the live advert keyspace over NATS (§9.2): that is
// a fact about who is up right now and it lives on the bus. `status`, `ls`,
// `blocked`, `describe` and `explain` are questions about the coordinator's
// ledger, which is a file, so they open it directly with -db — read-only,
// because a CLI that opened it the way the coordinator does would contend for
// leadership just to answer a question.
//
// `approve`, `reject`, `quota <queue> k=n` and `call` change that ledger, and
// they go to fabricd over -http instead. The file is the leader's (§13.1 rule
// 3): a second process writing it works right up until the write needed the
// coordinator to know, and then it does not. `enroll` mints §9.4 credentials
// for a node's worker, writing auth/ files next to the ledger — enroll is not
// a bus operation, it is the operator ssh'ing to the coordinator host.
//
// ponytail: no `submit` or `watch`. §9.2 names fabric.<cell>.task.submit and
// nothing subscribes it yet, because Submit is a call into the coordinator's
// own store. Adding a remote submit path here would be inventing that lane a
// phase early and guessing at its admission and idempotency behaviour.
package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"os"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"google.golang.org/protobuf/proto"

	"github.com/phenomenon0/fabric/bus"
	natsbus "github.com/phenomenon0/fabric/bus/nats"
	"github.com/phenomenon0/fabric/enroll"
	fabricv0 "github.com/phenomenon0/fabric/proto/fabric/v0"
	"github.com/phenomenon0/fabric/store"
)

func main() {
	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, "fabric:", err)
		os.Exit(1)
	}
}

const usage = `usage: fabric [flags] <command>

  status                           the whole cell in one read: workers, capabilities, queues, blocked
  ls                               what is callable right now
  describe <capability>            its contract, its price, and where it would run
  explain  <capability>            where it would run, and why every other worker would refuse
  call     <capability> <json>     invoke it; a gated one parks and prints the approve line
  mcp                              serve the same six verbs to an MCP client over stdio
  workers                          live adverts, over NATS
  blocked                          tasks waiting for a human (§14)
  approve <task-id>                release one of them
  reject  <task-id> <reason>       refuse it; the caller is told why
  quota   [queue [key=n ...]]      show or set a queue's resource ceiling (§7)
  enroll  <node>                   mint task-only §9.4 credentials for <node>'s worker

describe and explain take -attr key=value (repeatable) to constrain the
provider the way Submit will, and -queue to score against the quota a call
would actually be charged.

Use -cap <capability> before enroll (repeatable) to authorize only those
Command subjects; for example:
  fabric -cap probe.echo -cap llm.generate enroll pi

Enrollment credentials expire after 24 hours. Re-run the same enroll command
and deploy the replacement file before expiry; renewal keeps the worker's
private reply identity. Re-enrollment bounds a copied credential's lifetime,
but is not immediate revocation: for an emergency cut-off, stop and rotate the
authenticated authority/server.
`

func run() error {
	fs := flag.NewFlagSet("fabric", flag.ExitOnError)
	url := fs.String("nats", "nats://127.0.0.1:4222", "coordinator's NATS URL")
	cellN := fs.String("cell", "home", "cell name (§9.2 subject prefix)")
	creds := fs.String("creds", "", "NATS credentials file (§9.4); empty means no auth")
	var capabilities stringList
	fs.Var(&capabilities, "cap", "command capability to authorize during enroll (repeatable; task-only when omitted)")
	var attrs stringList
	fs.Var(&attrs, "attr", "constrain a capability to key=value (repeatable; describe/explain)")
	queue := fs.String("queue", "interactive", "queue to score placement against, and submit to (describe/explain/call)")
	httpAddr := fs.String("http", "127.0.0.1:4280", "fabricd's control surface, for the commands that write")
	timeout := fs.Duration("timeout", 5*time.Minute, "how long call waits for a reply")
	idempotencyKey := fs.String("idempotency-key", "", "stable key for retrying the same call without creating another task")
	// The default is fabricd's own, so the two binaries agree about the file
	// when both are run from the coordinator's working directory.
	db := fs.String("db", "fabric.db", "coordinator's SQLite ledger, read directly by the commands that only ask")
	fs.Usage = func() {
		fmt.Fprint(os.Stderr, usage)
		fs.PrintDefaults()
	}
	if err := fs.Parse(os.Args[1:]); err != nil {
		return err
	}
	args := fs.Args()
	if len(args) == 0 {
		fs.Usage()
		return fmt.Errorf("expected a command")
	}

	switch args[0] {
	case "mcp":
		// stdio owns the protocol: nothing may print to stdout but a JSON-RPC
		// response, and the store is never opened here — mcp talks to fabricd
		// over the same HTTP surface call does.
		return mcpCmd(*httpAddr, *db, *timeout)
	case "call":
		if len(args) != 3 {
			return fmt.Errorf("usage: fabric [-attr k=v ...] [-queue q] call <capability> '<json>'")
		}
		a, err := attrMap(attrs)
		if err != nil {
			return err
		}
		return callCmd(*httpAddr, *db, args[1], a, *queue, args[2], *timeout, *idempotencyKey)
	case "workers":
		return workers(*cellN, *url, *creds)
	case "enroll":
		if len(args) != 2 {
			return fmt.Errorf("usage: fabric [-cap capability ...] enroll <node>")
		}
		p, err := enroll.CLIWithCapabilities(args[1], *cellN, *db, capabilities)
		if err != nil {
			return err
		}
		fmt.Printf("wrote %s; ship it to %s over ssh/Tailscale and run fabric-worker with -creds %s (renew within %s)\n",
			p, args[1], p, enroll.CredentialTTL)
		return nil
	case "approve":
		if len(args) != 2 {
			return fmt.Errorf("usage: fabric approve <task-id>")
		}
		return post(*httpAddr, *db, "/tasks/"+args[1]+"/approve", nil, *timeout, &struct{}{})
	case "reject":
		if len(args) < 3 {
			// The reason is not optional: it is what Await hands the caller
			// instead of a result (§14), and "rejected: " with nothing after
			// it tells whoever is waiting nothing at all.
			return fmt.Errorf("usage: fabric reject <task-id> <reason>")
		}
		body, _ := json.Marshal(map[string]string{"reason": strings.Join(args[2:], " ")})
		return post(*httpAddr, *db, "/tasks/"+args[1]+"/reject", body, *timeout, &struct{}{})
	case "status", "ls", "describe", "explain", "blocked", "quota":
		st, err := store.OpenReadOnly(*db)
		if err != nil {
			return err
		}
		defer st.Close()
		switch args[0] {
		// The reads open the ledger file rather than talking to fabricd,
		// because fabric.Open with a Config.Store leads the cell: a CLI that
		// opened the coordinator's DB the same way the coordinator does would
		// contend for leadership just to answer a question. The handle is
		// read-only, so the next write added here fails on its first run
		// instead of landing in a file the coordinator leads (§13.1 rule 3).
		case "status":
			return statusCmd(st, time.Now())
		case "ls":
			return lsCmd(st, time.Now())
		case "describe", "explain":
			if len(args) != 2 {
				return fmt.Errorf("usage: fabric [-attr k=v ...] [-queue q] %s <capability>", args[0])
			}
			a, err := attrMap(attrs)
			if err != nil {
				return err
			}
			if args[0] == "describe" {
				return describeCmd(st, time.Now(), args[1], a, *queue)
			}
			return explainCmd(st, time.Now(), args[1], a, *queue)
		case "blocked":
			return blocked(st)
		default:
			return quota(st, *httpAddr, *db, *timeout, args[1:])
		}
	}
	fs.Usage()
	return fmt.Errorf("unknown command %q", args[0])
}

type stringList []string

func (s *stringList) String() string { return strings.Join(*s, ",") }

func (s *stringList) Set(v string) error {
	*s = append(*s, v)
	return nil
}

func blocked(st *store.Store) error {
	ts, err := st.Blocked(200)
	if err != nil {
		return err
	}
	if len(ts) == 0 {
		fmt.Println("nothing is waiting for a human")
		return nil
	}
	for _, t := range ts {
		fmt.Printf("%s\t%s\t%s\t%s\n", t.ID, t.Capability, t.BlockReason, t.CreatedAt.Format(time.RFC3339))
	}
	return nil
}

// quota prints §7's ceiling off the ledger and sets it through fabricd. The
// read-modify-write lives in the handler because SetQueue writes every column:
// a quota set through a partial struct would silently clear the weight and
// max_running the operator never mentioned.
func quota(st *store.Store, httpAddr, db string, timeout time.Duration, args []string) error {
	qs, err := st.Queues()
	if err != nil {
		return err
	}
	if len(args) == 0 {
		for _, q := range qs {
			fmt.Printf("%s\tweight=%g\tquota=%v\n", q.ID, q.Weight, q.Quota)
		}
		return nil
	}
	for _, q := range qs {
		if q.ID != args[0] {
			continue
		}
		if len(args) == 1 {
			fmt.Printf("%s\tweight=%g\tquota=%v\n", q.ID, q.Weight, q.Quota)
			return nil
		}
		quota := map[string]int64{}
		for _, kv := range args[1:] {
			k, v, ok := strings.Cut(kv, "=")
			if !ok {
				return fmt.Errorf("quota takes key=n, got %q", kv)
			}
			n, err := strconv.ParseInt(v, 10, 64)
			if err != nil {
				return fmt.Errorf("quota %s: %w", k, err)
			}
			quota[k] = n
		}
		body, _ := json.Marshal(map[string]any{"quota": quota})
		return post(httpAddr, db, "/queues/"+q.ID+"/quota", body, timeout, &struct{}{})
	}
	return fmt.Errorf("no queue %q", args[0])
}

func workers(cell, url, creds string) error {
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	b, err := natsbus.Open(ctx, natsbus.Config{Cell: cell, URL: url, Creds: creds})
	if err != nil {
		return err
	}
	defer b.Close()

	// The KV watch replays what is in FABRIC_WORKERS and then follows it; there
	// is no "list" on bus.Bus because nothing inside the fabric wants one — the
	// coordinator subscribes for good. So this collects the replay for a beat
	// and prints it, which is what a CLI snapshot of a live keyspace is.
	// A slice under a mutex, not a buffered channel: a channel needs a size,
	// and any size is a fleet this silently truncates — `fabric workers` on the
	// 65th node would print 64 of them and say nothing about the rest.
	var (
		mu  sync.Mutex
		ads []*fabricv0.Advert
	)
	sub, err := b.Watch(bus.KeyWorkers(cell), func(_ string, val []byte, gone bool) {
		if gone {
			return
		}
		var ad fabricv0.Advert
		if proto.Unmarshal(val, &ad) != nil {
			return
		}
		mu.Lock()
		ads = append(ads, &ad)
		mu.Unlock()
	})
	if err != nil {
		return err
	}
	defer sub.Unsubscribe()

	// The replay is not an event this can wait for the end of — the watch just
	// keeps following — so the snapshot is what arrived in a beat.
	time.Sleep(300 * time.Millisecond)
	mu.Lock()
	defer mu.Unlock()
	sort.Slice(ads, func(i, j int) bool { return ads[i].GetWorkerId() < ads[j].GetWorkerId() })

	if len(ads) == 0 {
		fmt.Println("no live workers")
		return nil
	}
	for _, ad := range ads {
		names := make([]string, 0, len(ad.GetCaps()))
		for _, c := range ad.GetCaps() {
			names = append(names, c.GetName())
		}
		fmt.Printf("%s\tnode=%s\tmax=%d\tdraining=%t\tcaps=%s\ttotal=%v\n",
			ad.GetWorkerId(), ad.GetNode(), ad.GetMaxConcurrency(), ad.GetDraining(),
			strings.Join(names, ","), ad.GetTotal().GetUnits())
	}
	return nil
}
