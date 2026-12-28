//go:build linux

package agentd_test

import (
	"context"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/phenomenon0/fabric"
	agentd "github.com/phenomenon0/fabric/adapters/agentd"
)

// Phase 3: agent.run must not be advertised unless the platform's durable
// workspace gate is verified and the run root is named. Registration fails
// closed, before the advert exists, so an unsupported or unconfigured node
// never takes an Assign whose every attempt would fail at run time.
func TestRegisterRefusesBeforeAdvertisingWithoutVerifiedWorkspace(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	db := filepath.Join(t.TempDir(), "fabric.db")
	f, err := fabric.Open(ctx, fabric.Config{
		Node: "omen", Store: db, Resources: fabric.Resources{"cpu_milli": 4000},
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { f.Close() })

	// An embedder that fails to name a run root must not advertise agent.run.
	if err := agentd.Register(ctx, f, agentd.Config{LLMModel: "fake", MaxSteps: 1}); err == nil {
		t.Fatal("agentd.Register accepted an empty WorkspaceRoot")
	}
	assertNoAgentRun(t, f)

	// A root does not rescue a platform without the fd-relative workspace gate:
	// the gate is compiled per platform (workspaceGateAvailable), so a node
	// whose implementation is absent refuses registration here rather than at
	// the first run. On this (linux) host the gate exists, so this asserts the
	// happy path keeps advertising — the negative platform branch is exercised
	// by the !linux build.
	if err := agentd.Register(ctx, f, agentd.Config{WorkspaceRoot: t.TempDir(), LLMModel: "fake", MaxSteps: 1}); err != nil {
		t.Fatalf("agentd.Register with a real root on the linux gate: %v", err)
	}
	found := false
	for _, c := range f.Advert().GetCaps() {
		if c.GetName() == agentd.Cap {
			found = true
		}
	}
	if !found {
		t.Fatal("agent.run was not advertised after a successful registration")
	}
}

func assertNoAgentRun(t *testing.T, f *fabric.Fabric) {
	t.Helper()
	for _, c := range f.Advert().GetCaps() {
		if c.GetName() == agentd.Cap {
			t.Fatalf("agent.run advertised despite an invalid agentd configuration (%s)", c.GetName())
		}
		if strings.Contains(c.GetName(), "agent") {
			t.Fatalf("unexpected agent-shaped capability advertised: %s", c.GetName())
		}
	}
}
