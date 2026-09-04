package sched

import (
	"sort"
	"time"

	"github.com/phenomenon0/fabric/store"
)

// Placement is what a dry run can honestly say: where a task would go right
// now, what each candidate would cost, and — for every live worker that is not
// a candidate — which filter dropped it.
//
// Its ceiling is Invariant II. The coordinator chooses but the worker's ACK is
// the reservation, so this predicts an intent, never an outcome: by the time a
// real Submit runs, a heartbeat may have aged out, another task may have taken
// the headroom, or the worker may refuse. Callers render Caveat verbatim rather
// than paraphrasing it, because a dry run presented as a guarantee is worse
// than no dry run.
type Placement struct {
	Candidates []Candidate
	Rejected   []Rejection
	// QuotaBlocked is set when a candidate was dropped only because its
	// queue is at quota on that node — the one rejection reason that clears
	// on its own, without an operator or a new worker.
	QuotaBlocked bool
	Caveat       string
}

// Candidate is one worker/instance pair that would accept the task, with the
// §8 score placement would rank it by. Best first.
type Candidate struct {
	Worker string
	Node   string
	Score  float64
	// Need is what this instance would reserve — the task's own Requires
	// raised to what the chosen instance advertises (Invariant XI), which is
	// why it belongs to the candidate and not to the task.
	Need  map[string]int64
	Attrs map[string]string
}

// Rejection is a live worker that placement would skip, and the filter that
// skipped it. A worker appears once per reason it was dropped for.
type Rejection struct {
	Worker string
	Node   string
	Why    string
}

// Explain runs the same filter and score placement runs, against the same
// per-cycle view, and stops before the bus call. It reserves nothing and
// writes nothing.
//
// t is a task-shaped question, not necessarily a row: Describe builds one from
// a resolved capability's contract columns to ask "where would this go", and
// Watch passes a real eligible row to ask "why is this not moving". Both get
// the same answer because both go through rank.
func Explain(st *store.Store, now time.Time, t *store.Task) (Placement, error) {
	p, err := newPass(st, now)
	if err != nil {
		return Placement{}, err
	}
	var rej []Rejection
	cands, quotaBlocked := rank(now, t, p, func(w *store.Worker, why string) {
		rej = append(rej, Rejection{Worker: w.ID, Node: workerNode(w), Why: why})
	})
	out := Placement{
		Rejected:     rej,
		QuotaBlocked: quotaBlocked,
		Caveat: "placement intent only: the worker's ACK is the reservation, adverts, headroom and quota all move between now and Submit, " +
			"and quarantine is not visible from here — a node this lists may be one the coordinator is currently passing over",
	}
	for _, c := range cands {
		out.Candidates = append(out.Candidates, Candidate{
			Worker: c.w.ID,
			Node:   workerNode(c.w),
			Score:  c.score,
			Need:   c.need,
			Attrs:  c.cp.GetAttrs(),
		})
	}
	// rank leaves candidates best-first but says nothing about the order of
	// the rejected, which follows store.Workers'. Sort so two runs against an
	// unchanged fleet print the same explanation.
	sort.SliceStable(rej, func(i, j int) bool {
		if rej[i].Worker != rej[j].Worker {
			return rej[i].Worker < rej[j].Worker
		}
		return rej[i].Why < rej[j].Why
	})
	return out, nil
}
