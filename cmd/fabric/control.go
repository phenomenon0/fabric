package main

// The renderings of §22's read verbs. Every one of them is a print loop over
// something fabric.Overview/List/Describe/Explain already decided: no filtering,
// no liveness rule, no scoring here. That is the whole point of the split — the
// CLI, fabricd's HTTP and the MCP server are three views of one answer, and a
// view that computed anything itself would be a fourth definition to keep in
// sync, which §17's adapter table already proved nobody does.

import (
	"fmt"
	"sort"
	"strings"
	"time"

	fabric "github.com/phenomenon0/fabric"
	"github.com/phenomenon0/fabric/sched"
	"github.com/phenomenon0/fabric/store"
)

func statusCmd(st *store.Store, now time.Time) error {
	s, err := fabric.Overview(st, now)
	if err != nil {
		return err
	}
	fmt.Println("WORKERS")
	if len(s.Workers) == 0 {
		fmt.Println("  none — no worker has ever heartbeated into this ledger")
	}
	for _, w := range s.Workers {
		state := "live"
		if w.Draining {
			state = "draining"
		} else if !w.Alive {
			state = "dead " + now.Sub(w.LastHeartbeat).Round(time.Second).String() + " ago"
		}
		fmt.Printf("  %s\tnode=%s\t%s\tfree=%s\tcaps=%s\n",
			w.ID, w.Node, state, units(w.Free), strings.Join(w.Caps, ","))
	}

	fmt.Println("CAPABILITIES")
	if len(s.Caps) == 0 {
		fmt.Println("  none — nothing live is advertising")
	}
	for _, c := range s.Caps {
		gate := ""
		if c.Gated {
			gate = "\tGATED (§14: needs approval)"
		}
		fmt.Printf("  %s\tproviders=%s%s\n", c.Name, strings.Join(c.Providers, ","), gate)
	}

	fmt.Println("QUEUES")
	for _, q := range s.Queues {
		fmt.Printf("  %s\tweight=%g\tactive=%d\teligible=%d\tpending=%d\tquota=%s\n",
			q.ID, q.Weight, q.Active, q.Eligible, q.Pending, units(q.Quota))
	}

	fmt.Println("BLOCKED")
	if len(s.Blocked) == 0 {
		fmt.Println("  nothing is waiting for a human")
	}
	for _, b := range s.Blocked {
		fmt.Printf("  %s\t%s\t%s\tsince=%s\n", b.ID, b.Capability, b.Reason, b.Since.Format(time.RFC3339))
	}

	if len(s.Next) > 0 {
		fmt.Println("NEXT")
		for _, n := range s.Next {
			fmt.Println("  " + n)
		}
	}
	return nil
}

func lsCmd(st *store.Store, now time.Time) error {
	caps, err := fabric.List(st, now)
	if err != nil {
		return err
	}
	if len(caps) == 0 {
		fmt.Println("no live worker is advertising anything")
		return nil
	}
	for _, c := range caps {
		flags := []string{"risk=" + or(c.Risk, "unset"), "effect=" + or(c.SideEffect, "unset")}
		if c.Idempotent {
			flags = append(flags, "idempotent")
		}
		if c.Gated {
			flags = append(flags, "GATED")
		}
		fmt.Printf("%s\t%s\tproviders=%d\n", c.Name, strings.Join(flags, " "), len(c.Providers))
		for _, a := range c.Attrs {
			fmt.Printf("  \t%s\n", kv(a))
		}
	}
	return nil
}

func describeCmd(st *store.Store, now time.Time, name string, attrs map[string]string, queue string) error {
	d, err := fabric.Describe(st, now, name, attrs, queue)
	if err != nil {
		return err
	}
	fmt.Printf("%s\n", d.Name)
	fmt.Printf("  providers   %s\n", strings.Join(d.Providers, ", "))
	fmt.Printf("  request     %s  fp=%s\n", or(d.RequestType, "(untyped)"), short(d.RequestFP))
	fmt.Printf("  reply       %s  fp=%s\n", or(d.ReplyType, "(untyped)"), short(d.ReplyFP))
	fmt.Printf("  requires    %s\n", units(d.Requires))
	fmt.Printf("  risk        %s / %s  idempotent=%t\n", or(d.Risk, "unset"), or(d.SideEffect, "unset"), d.Idempotent)
	if d.TimeoutMS > 0 {
		fmt.Printf("  timeout     %s\n", time.Duration(d.TimeoutMS)*time.Millisecond)
	}
	if d.CostPerCallMicro > 0 || d.CostPerUnitMicro > 0 {
		fmt.Printf("  cost        %d µ/call + %d µ/%s\n", d.CostPerCallMicro, d.CostPerUnitMicro, or(d.CostUnit, "unit"))
	}
	for _, a := range d.Attrs {
		fmt.Printf("  attrs       %s\n", kv(a))
	}
	if d.Gated {
		fmt.Println("  GATED       §14: a call parks as blocked and waits for `fabric approve`")
	}
	printPlacement(d.Placement)
	fmt.Println("NEXT")
	fmt.Println("  " + d.Call)
	return nil
}

func explainCmd(st *store.Store, now time.Time, name string, attrs map[string]string, queue string) error {
	p, err := fabric.Explain(st, now, name, attrs, queue)
	if err != nil {
		return err
	}
	printPlacement(p)
	return nil
}

func printPlacement(p sched.Placement) {
	fmt.Println("WOULD RUN ON")
	if len(p.Candidates) == 0 {
		fmt.Println("  nowhere")
	}
	for i, c := range p.Candidates {
		lead := "  "
		if i == 0 {
			lead = "> "
		}
		fmt.Printf("%s%s\tnode=%s\tscore=%.1f\tneeds=%s\t%s\n",
			lead, c.Worker, c.Node, c.Score, units(c.Need), kv(c.Attrs))
	}
	if len(p.Rejected) > 0 {
		fmt.Println("WOULD NOT")
		for _, r := range p.Rejected {
			fmt.Printf("  %s\tnode=%s\t%s\n", r.Worker, r.Node, r.Why)
		}
	}
	if p.QuotaBlocked {
		fmt.Println("  (a queue quota is the only thing in the way — it clears on its own; see `fabric quota`)")
	}
	fmt.Println("  note: " + p.Caveat)
}

func or(s, alt string) string {
	if s == "" {
		return alt
	}
	return s
}

func short(fp string) string {
	if len(fp) > 12 {
		return fp[:12]
	}
	return or(fp, "none")
}

func units(m map[string]int64) string {
	if len(m) == 0 {
		return "-"
	}
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	parts := make([]string, 0, len(keys))
	for _, k := range keys {
		parts = append(parts, fmt.Sprintf("%s=%d", k, m[k]))
	}
	return strings.Join(parts, " ")
}

func kv(m map[string]string) string {
	if len(m) == 0 {
		return ""
	}
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	parts := make([]string, 0, len(keys))
	for _, k := range keys {
		parts = append(parts, k+"="+m[k])
	}
	return strings.Join(parts, " ")
}

// attrMap parses the repeatable -attr k=v flag.
func attrMap(pairs []string) (map[string]string, error) {
	if len(pairs) == 0 {
		return nil, nil
	}
	out := make(map[string]string, len(pairs))
	for _, p := range pairs {
		k, v, ok := strings.Cut(p, "=")
		if !ok {
			return nil, fmt.Errorf("-attr takes key=value, got %q", p)
		}
		out[k] = v
	}
	return out, nil
}
