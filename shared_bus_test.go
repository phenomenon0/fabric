package fabric_test

import (
	"bytes"
	"context"
	"errors"
	"io"
	"log/slog"
	"path/filepath"
	"testing"
	"time"

	"github.com/phenomenon0/fabric"
	"github.com/phenomenon0/fabric/bus/inproc"
)

func TestCallerSuppliedInprocBusStillHasOneCoordinator(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	b := inproc.New()
	quiet := slog.New(slog.NewTextHandler(io.Discard, nil))
	openCoordinator := func(dir, node string) (*fabric.Fabric, error) {
		return fabric.Open(ctx, fabric.Config{
			Node: node, Bus: b, Store: filepath.Join(dir, "fabric.db"),
			Objects: filepath.Join(dir, "objects"), Log: quiet,
		})
	}
	first, err := openCoordinator(t.TempDir(), "first")
	if err != nil {
		t.Fatalf("first coordinator: %v", err)
	}
	t.Cleanup(func() { _ = first.Close() })

	second, err := openCoordinator(t.TempDir(), "second")
	if second != nil {
		t.Cleanup(func() { _ = second.Close() })
	}
	var ferr *fabric.Error
	if !errors.As(err, &ferr) || ferr.Code != fabric.ErrStaleCoordinator.Code {
		t.Fatalf("second coordinator on a caller-supplied inproc bus = %v, want %s",
			err, fabric.ErrStaleCoordinator.Code)
	}
}

func TestCallerSuppliedInprocBusPublishesObjectsBetweenNodes(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	b := inproc.New()
	quiet := slog.New(slog.NewTextHandler(io.Discard, nil))
	openNode := func(dir, node string) *fabric.Fabric {
		t.Helper()
		f, err := fabric.Open(ctx, fabric.Config{
			Node: node, Bus: b, Objects: filepath.Join(dir, "objects"), Log: quiet,
		})
		if err != nil {
			t.Fatalf("open %s: %v", node, err)
		}
		t.Cleanup(func() { _ = f.Close() })
		return f
	}
	a := openNode(t.TempDir(), "a")
	c := openNode(t.TempDir(), "b")
	payload := bytes.Repeat([]byte("shared-object"), 8192)
	ref, err := fabric.Put(ctx, a, bytes.NewReader(payload), "application/octet-stream")
	if err != nil {
		t.Fatalf("put: %v", err)
	}
	r, err := fabric.Get(ctx, c, ref)
	if err != nil {
		t.Fatalf("get on peer: %v", err)
	}
	defer r.Close()
	got, err := io.ReadAll(r)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(got, payload) {
		t.Fatalf("peer read %d bytes, want %d", len(got), len(payload))
	}
}
