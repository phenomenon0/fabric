package evidence

// Arm-state journal: an engine-owned append-only record of operator
// Activate/Deactivate transitions, so a restarted engine can tell the operator
// "the gate you armed silently disarmed — re-arm after a comparison window"
// instead of presenting a pristine, inactive gate with no history. The journal
// is a JSON-lines file written with the caller-clock discipline (recorded_at_ms
// from the engine's injectable clock, never a wall clock read inside the
// engine), fsynced per marker, and read only at construction.
//
// It deliberately does NOT ride the store's evidence_events table: that table
// is append-only per provider-outcome and its kind CHECK admits only the five
// outcome tokens, so an 'arm'/'disarm' sentinel row would need a store change.
// A separate engine-owned journal keeps the marker out of the outcome stream
// without editing the store.

import (
	"bufio"
	"encoding/json"
	"os"
	"strings"
)

type armMarker struct {
	Op      string `json:"op"` // "arm" | "disarm"
	AtMS    int64  `json:"at_ms"`
	Reason  string `json:"reason,omitempty"`
	PolicyV int    `json:"policy_v,omitempty"`
}

// appendArmMarkerLocked records one operator arm-state transition. s.mu is
// held by the caller (Activate/Deactivate). A failed journal write on arm is
// surfaced by the caller; on disarm it is best-effort (disabling must never be
// able to fail).
func (s *Store) appendArmMarkerLocked(op, reason string) error {
	if s.armPath == "" {
		return nil
	}
	m := armMarker{Op: op, AtMS: s.now().UnixMilli(), Reason: reason, PolicyV: s.policy.Version}
	b, err := json.Marshal(m)
	if err != nil {
		return err
	}
	f, err := os.OpenFile(s.armPath, os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0o600)
	if err != nil {
		return err
	}
	_, werr := f.Write(append(b, '\n'))
	serr := f.Sync()
	cerr := f.Close()
	if werr != nil {
		return werr
	}
	if serr != nil {
		return serr
	}
	return cerr
}

// lastArmMarker returns the op of the last marker in the journal ("" when the
// journal is missing, empty, or malformed at the tail — a readable tail is a
// full line, so a torn final line is ignored, mirroring the caller-clock
// "unknown tail" discipline).
func lastArmMarker(path string) string {
	f, err := os.Open(path)
	if err != nil {
		return ""
	}
	defer f.Close()
	last := ""
	sc := bufio.NewScanner(f)
	sc.Buffer(make([]byte, 64*1024), 1024*1024)
	for sc.Scan() {
		line := strings.TrimSpace(sc.Text())
		if line == "" {
			continue
		}
		var m armMarker
		if json.Unmarshal([]byte(line), &m) != nil {
			continue
		}
		if m.Op == "arm" || m.Op == "disarm" {
			last = m.Op
		}
	}
	return last
}

// armNote is the operator-facing text for an engine whose persisted arm
// predates this process.
func armNote() string {
	return "armed-before-restart: the gate silently disarmed when this engine restarted and needs re-arm after a comparison window records"
}
