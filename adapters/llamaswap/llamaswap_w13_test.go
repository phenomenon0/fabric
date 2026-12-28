package llamaswap

import (
	"context"
	"testing"

	"github.com/phenomenon0/fabric"
	fabricv0 "github.com/phenomenon0/fabric/proto/fabric/v0"
	"github.com/phenomenon0/fabric/resourcebroker/evidence"
)

// providerNode is the single decision point for provider-key identity.
func TestProviderNodeRefusesEmptyAdvertNode(t *testing.T) {
	const url = "http://127.0.0.1:8080"
	// Fabric-less embedder: documented URL fallback.
	if got, err := providerNode(nil, url); err != nil || got != url {
		t.Fatalf("embedder provider = %q, %v; want URL fallback", got, err)
	}
	// Attached advert with a real node: node wins.
	if got, err := providerNode(&fabricv0.Advert{Node: "alpha"}, url); err != nil || got != "alpha" {
		t.Fatalf("attached provider = %q, %v; want the advert node", got, err)
	}
	// Attached advert with an EMPTY node: refuse — never fall back to the URL,
	// which would split outcome keys from the coordinator's node-keyed
	// decisions.
	if got, err := providerNode(&fabricv0.Advert{Node: ""}, url); err == nil {
		t.Fatalf("empty-node advert fell back to %q; must refuse", got)
	}

}

// An empty advert node cannot reach the recorder through the supported
// constructor: fabric.Open fails closed on an empty Config.Node, so the
// attached-but-empty-node split state (URL-keyed rows while decisions key by
// node) is unreachable in production wiring; providerNode additionally refuses
// it at the seam (never a URL fallback) as defense in depth for any future
// wiring that builds an advert another way.
func TestEmptyAdvertNodeIsRefusedBeforeAnyOutcome(t *testing.T) {
	dir := t.TempDir()
	f, err := fabric.Open(context.Background(), fabric.Config{
		Node: "", Objects: dir, Store: dir + "/db", Log: quiet(),
	})
	if f != nil {
		f.Close()
		t.Fatal("fabric with an empty node opened; the constructor must fail closed")
	}
	if err == nil {
		t.Fatal("fabric.Open accepted an empty node")
	}
}

// The fabric-less embedder path keeps the documented URL keying (no fabric
// attached => no node to split from).
func TestEmbedderWithoutFabricKeepsURLEvidenceKeys(t *testing.T) {
	conf := testConfig(t, model{"big", 4096})
	ev := evidence.New(evidence.Config{})
	a, err := newAdapter(nil, Config{URL: "http://127.0.0.1:0", ConfigPath: conf, Log: quiet(), Evidence: ev})
	if err != nil {
		t.Fatal(err)
	}
	key, err := a.evidenceKey("big")
	if err != nil {
		t.Fatalf("embedder evidence key errored: %v", err)
	}
	if key.Provider != "http://127.0.0.1:0" {
		t.Fatalf("embedder evidence key provider = %q, want the URL", key.Provider)
	}
}
