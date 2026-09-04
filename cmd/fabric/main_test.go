package main

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	jwt "github.com/nats-io/jwt/v2"

	"github.com/phenomenon0/fabric/bus"
)

func TestEnrollCapabilityFlagsAreExplicitAndRepeatable(t *testing.T) {
	dir := t.TempDir()
	db := filepath.Join(dir, "fabric.db")
	oldArgs := os.Args
	t.Cleanup(func() { os.Args = oldArgs })
	os.Args = []string{"fabric", "-db", db, "-cap", "probe.echo", "-cap", "llm.generate", "enroll", "nodeA"}
	if err := run(); err != nil {
		t.Fatal(err)
	}
	b, err := os.ReadFile(filepath.Join(dir, "auth", "nodeA.creds"))
	if err != nil {
		t.Fatal(err)
	}
	tok, err := jwt.ParseDecoratedJWT(b)
	if err != nil {
		t.Fatal(err)
	}
	uc, err := jwt.DecodeUserClaims(tok)
	if err != nil {
		t.Fatal(err)
	}
	for _, want := range []string{
		bus.SubjCmd("home", "probe.echo"),
		bus.SubjCmdAt("home", "nodeA", "probe.echo"),
		bus.SubjCmd("home", "llm.generate"),
		bus.SubjCmdAt("home", "nodeA", "llm.generate"),
	} {
		if !has(uc.Permissions.Sub.Allow, want) {
			t.Fatalf("command enrollment missing %q in %v", want, uc.Permissions.Sub.Allow)
		}
	}
	if has(uc.Permissions.Sub.Allow, bus.SubjCmd("home", ">")) {
		t.Fatalf("enrollment granted a wildcard command subscription: %v", uc.Permissions.Sub.Allow)
	}
}

func TestEnrollWithoutCapIsTaskOnlyAndRejectsWildcardCapability(t *testing.T) {
	dir := t.TempDir()
	oldArgs := os.Args
	t.Cleanup(func() { os.Args = oldArgs })
	os.Args = []string{"fabric", "-db", filepath.Join(dir, "fabric.db"), "enroll", "nodeA"}
	if err := run(); err != nil {
		t.Fatal(err)
	}
	b, err := os.ReadFile(filepath.Join(dir, "auth", "nodeA.creds"))
	if err != nil {
		t.Fatal(err)
	}
	tok, err := jwt.ParseDecoratedJWT(b)
	if err != nil {
		t.Fatal(err)
	}
	uc, err := jwt.DecodeUserClaims(tok)
	if err != nil {
		t.Fatal(err)
	}
	for _, sub := range uc.Permissions.Sub.Allow {
		if strings.HasPrefix(sub, "fabric.home.cmd.") || strings.Contains(sub, ".cmd.") {
			t.Fatalf("task-only enrollment granted command access %q", sub)
		}
	}

	os.Args = []string{"fabric", "-db", filepath.Join(t.TempDir(), "fabric.db"), "-cap", "*", "enroll", "nodeB"}
	if err := run(); err == nil {
		t.Fatal("wildcard capability was accepted")
	}
}

func has(values []string, want string) bool {
	for _, value := range values {
		if value == want {
			return true
		}
	}
	return false
}
