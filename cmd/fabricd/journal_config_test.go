package main

import (
	"context"
	"io"
	"log/slog"
	"testing"
)

func TestProtectedModeRefusesUnsafeStartupBeforeOpeningStorage(t *testing.T) {
	for _, cfg := range []config{
		{journal: true, cell: "home"},
		{journal: true, journalSync: true, cell: "home"},
		{journal: true, natsURL: "nats://127.0.0.1:1", cell: "home"},
		{journalProvision: true, cell: "home"},
	} {
		if err := serve(context.Background(), func() {}, cfg, slog.New(slog.NewTextHandler(io.Discard, nil))); err == nil {
			t.Fatalf("unsafe config accepted: %+v", cfg)
		}
	}
}
