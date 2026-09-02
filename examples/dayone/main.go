// Command dayone is BLUEPRINT §15.1, compiled: one process that is both the
// worker and the caller, on the in-process bus, against the llama-swap that is
// already running on this machine.
//
// §15.1 writes the two halves as two programs on two nodes over NATS. They are
// one here because of the last line of that section — "the same script works
// with Bus: InProcess() and every adapter loaded locally (Invariant VII)" —
// and that is the version worth checking in: it needs no cell, no server, and
// it fails on this machine for exactly the reasons it would fail on the real
// one.
//
// It exercises both lanes §4 separates: Do for the Command (synchronous, no
// queue, no lease) and Submit/Await for the Task (durable row, admission,
// placement, lease).
//
//	go run ./examples/dayone -prompt "name three things"
package main

import (
	"context"
	"flag"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"path/filepath"
	"syscall"
	"time"

	"github.com/phenomenon0/fabric"
	"github.com/phenomenon0/fabric/adapters/llamaswap"
	fabricv0 "github.com/phenomenon0/fabric/proto/fabric/v0"
)

func main() {
	url := flag.String("llama-swap", "http://127.0.0.1:8080", "llama-swap base URL")
	conf := flag.String("config", filepath.Join(os.Getenv("HOME"), ".config/llama-swap/config.yaml"), "llama-swap config.yaml")
	dir := flag.String("dir", filepath.Join(os.TempDir(), "fabric-dayone"), "state directory")
	prompt := flag.String("prompt", "In one sentence: what is a work fabric?", "the user message")
	model := flag.String("model", "", "constrain the Task to one model in llama-swap's config; empty lets §8 choose")
	flag.Parse()

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	if err := run(ctx, *url, *conf, *dir, *prompt, *model); err != nil {
		slog.Error("dayone", "err", err)
		os.Exit(1)
	}
}

func run(ctx context.Context, url, conf, dir, prompt, model string) error {
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return err
	}
	f, err := fabric.Open(ctx, fabric.Config{
		Node: "omen", Cell: "home",
		Store:   filepath.Join(dir, "home.db"),
		Objects: filepath.Join(dir, "cas"),
		// What this node is willing to spend on work. The reservation
		// llamaswap advertises per model is checked against it (§8), so a
		// model bigger than the GPU is simply never placed here.
		Resources: fabric.Resources{"vram_bytes": 24 << 30},
	})
	if err != nil {
		return err
	}
	defer f.Close()

	if err := llamaswap.Register(ctx, f, llamaswap.Config{URL: url, ConfigPath: conf}); err != nil {
		return err
	}

	req := &fabricv0.GenerateRequest{
		Messages:  []*fabricv0.ChatMessage{{Role: "user", Content: prompt}},
		MaxTokens: 128,
	}

	// Command: answered by whichever provider holds the queue group, with no
	// row in the table. The model is unnamed, so the adapter picks the one
	// llama-swap already has in VRAM — the 40-second decision (§8.1).
	cmd, err := fabric.Do[*fabricv0.GenerateReply](ctx, f, "llm.generate", req,
		fabric.Timeout(2*time.Minute))
	if err != nil {
		return fmt.Errorf("Do: %w", err)
	}
	fmt.Printf("Do   [%s] %s\n", cmd.GetModel(), cmd.GetText())

	// Task: the same call through the table. It is admitted by the
	// `interactive` queue, placed by §8 (which prefers the resident model), leased, and its
	// reply is durable whether or not this process is still waiting.
	//
	// -model is an attr, not a field of the request. On this lane placement
	// chooses the instance and reserves that model's VRAM before the handler
	// runs, so the thing that has to be constrained is what §8 filters on;
	// GenerateRequest.model is the caller asserting which model answered, and
	// a body that disagrees with the placement is refused (Invariant XI).
	// Left empty, §8 takes whatever llama-swap already has in VRAM.
	opts := []fabric.TaskOption{fabric.Queue("interactive")}
	if model != "" {
		opts = append(opts, fabric.Attr("model", model))
	}
	id, err := fabric.Submit(ctx, f, "llm.generate", req, opts...)
	if err != nil {
		return fmt.Errorf("Submit: %w", err)
	}
	out, err := fabric.Await[*fabricv0.GenerateReply](ctx, f, id)
	if err != nil {
		return fmt.Errorf("Await %s: %w", id, err)
	}
	fmt.Printf("Task [%s] %s\n", out.GetModel(), out.GetText())
	return nil
}
