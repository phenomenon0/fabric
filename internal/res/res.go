// Package res is the Resources arithmetic of BLUEPRINT §4.1, on the bare
// map[string]int64.
//
// It exists because store/, sched/ and worker/ all need Fits — the placement
// filter, the worker's reservation ledger and the queue quota check are the
// same question asked at three layers — and none of them can import the root
// package, which imports them. fabric.Resources is still the public type; its
// methods delegate here so there is one implementation and no drift.
package res

import "math"

// Valid reports whether a resource vector can represent capacity or demand.
// Negative quantities turn subtraction into capacity creation, and an empty
// key cannot be named consistently in diagnostics or policy.
func Valid(r map[string]int64) bool {
	for k, v := range r {
		if k == "" || v < 0 {
			return false
		}
	}
	return true
}

// Fits reports whether want can be carved out of have: for every key in want,
// want[k] <= have[k]. A key have does not declare reads 0, so asking for a
// resource this node never advertised always fails — that is the point, an
// undeclared exclusive unit ("radio.ibss") must not be silently available.
func Fits(have, want map[string]int64) bool {
	if !Valid(have) || !Valid(want) {
		return false
	}
	for k, v := range want {
		if v > have[k] {
			return false
		}
	}
	return true
}

// Sub returns a - b over the union of both key sets. Keys present only in b go
// negative rather than vanishing, so an over-subscription is visible to the
// caller instead of rounding away to zero.
func Sub(a, b map[string]int64) map[string]int64 {
	out := make(map[string]int64, len(a)+len(b))
	for k, v := range a {
		out[k] = v
	}
	for k, v := range b {
		out[k] = out[k] - v
	}
	return out
}

// Add accumulates o into dst. It is how free capacity is derived: the
// coordinator sums reserved_json over every leased/running row each cycle
// (§8), and the worker sums its ledger.
func Add(dst, o map[string]int64) {
	for k, v := range o {
		if v < 0 || dst[k] < 0 || v > math.MaxInt64-dst[k] {
			// An impossible aggregate must fail closed in every subsequent Fits
			// check rather than wrap negative and look like free capacity.
			dst[k] = -1
			continue
		}
		dst[k] += v
	}
}

// Frac is r[k] as a fraction of total[k]. An undeclared total answers 1, not 0
// — see fabric.Resources.Frac for why the VRAM-pressure term needs that.
func Frac(r, total map[string]int64, k string) float64 {
	t := total[k]
	if t == 0 {
		return 1
	}
	return float64(r[k]) / float64(t)
}

// Max is the per-key maximum of a and b, over the union of both key sets.
//
// It is how placement books what it actually chose (§8): a task's Requires is
// the estimate frozen at Submit from whichever capability instance resolved
// then, and the instance the score picks a cycle later may be a bigger model on
// the same worker. The reservation has to cover both — the caller's own floor
// and the instance's advertised need — or Invariant XI's one arbiter is booking
// weights nobody accounted for.
func Max(a, b map[string]int64) map[string]int64 {
	out := make(map[string]int64, len(a)+len(b))
	for k, v := range a {
		out[k] = v
	}
	for k, v := range b {
		if v > out[k] {
			out[k] = v
		}
	}
	return out
}
