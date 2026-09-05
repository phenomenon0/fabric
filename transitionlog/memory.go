package transitionlog

import (
	"context"
	"sync"
)

// Memory implements the protocol for isolated tests. It offers no persistence
// and must not be selected by a production durability configuration.
type Memory struct {
	mu       sync.Mutex
	entries  []Entry
	commands map[string]Entry
}

var _ Log = (*Memory)(nil)

func NewMemory() *Memory { return &Memory{commands: make(map[string]Entry)} }

func (m *Memory) Append(ctx context.Context, r Record) (Receipt, error) {
	r, _, digest, err := CanonicalRecord(r)
	if err != nil {
		return Receipt{}, err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return Receipt{}, err
	}
	if existing, ok := m.commands[r.CommandID]; ok {
		if existing.Receipt.Digest != digest {
			return Receipt{}, ErrCommandConflict
		}
		return existing.Receipt, nil
	}
	if err := checkAppend(m.head(), r); err != nil {
		return Receipt{}, err
	}
	e := Entry{Record: r, Receipt: receipt(r, uint64(len(m.entries))+1, digest)}
	m.entries = append(m.entries, e)
	m.commands[r.CommandID] = e
	return e.Receipt, nil
}

func (m *Memory) head() Head {
	if len(m.entries) == 0 {
		return Head{}
	}
	last := m.entries[len(m.entries)-1].Receipt
	return Head{Sequence: last.Sequence, Term: last.Term}
}

func (m *Memory) Head(ctx context.Context) (Head, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.head(), ctx.Err()
}

func (m *Memory) Resolve(ctx context.Context, commandID string) (Entry, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return Entry{}, err
	}
	e, ok := m.commands[commandID]
	if !ok {
		return Entry{}, ErrNotFound
	}
	return clone(e), nil
}

func (m *Memory) Read(ctx context.Context, from uint64, limit int) ([]Entry, error) {
	if err := checkLimit(limit); err != nil {
		return nil, err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if from == 0 {
		from = 1
	}
	var out []Entry
	for seq := from; seq <= uint64(len(m.entries)) && len(out) < limit; seq++ {
		out = append(out, clone(m.entries[seq-1]))
	}
	return out, nil
}
