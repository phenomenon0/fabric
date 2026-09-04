package main

import (
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

// tokenDir stands in for fabricd's ledger directory: the CLI finds the bearer
// token beside the DB file, so the tests need one there and nothing else.
func tokenDir(t *testing.T) string {
	t.Helper()
	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, "http.token"), []byte("tok\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	return filepath.Join(dir, "fabric.db")
}

// Every tool tools/list advertises must reach the route it claims. The MCP
// server is a rendering with no logic of its own (§22), so the only thing it
// can get wrong is this mapping — and a tool that is advertised but dispatches
// nowhere is exactly the drift §17's adapter table already cost this project
// once.
func TestEveryAdvertisedToolReachesItsRoute(t *testing.T) {
	var got []string
	var lastBody []byte
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer tok" {
			t.Errorf("tool call carried %q, not the token beside the ledger", r.Header.Get("Authorization"))
		}
		if b, _ := io.ReadAll(r.Body); len(b) > 0 {
			lastBody = b
		}
		got = append(got, r.Method+" "+r.URL.RequestURI())
		w.Write([]byte(`{"ok":true}`))
	}))
	defer srv.Close()
	addr := strings.TrimPrefix(srv.URL, "http://")
	db := tokenDir(t)

	args := map[string]any{
		"capability":      "probe.echo",
		"attrs":           map[string]string{"model": "q3"},
		"queue":           "batch",
		"request":         json.RawMessage(`{"text":"hi"}`),
		"task_id":         "T1",
		"idempotency_key": "client/run/tool-1",
	}
	want := map[string]string{
		"fabric_status":   "GET /status",
		"fabric_ls":       "GET /capabilities",
		"fabric_describe": "GET /capabilities/probe.echo?attr=model%3Dq3&queue=batch",
		"fabric_explain":  "GET /capabilities/probe.echo/explain?attr=model%3Dq3&queue=batch",
		"fabric_task":     "GET /tasks/T1",
		"fabric_call":     "POST /call",
	}
	tools := mcpTools()
	if len(tools) != len(want) {
		t.Fatalf("tools/list advertises %d tools, the dispatcher knows %d", len(tools), len(want))
	}
	for _, tl := range tools {
		w, ok := want[tl.Name]
		if !ok {
			t.Fatalf("tools/list advertises %q, which reaches no route", tl.Name)
		}
		got = nil
		params, _ := json.Marshal(map[string]any{"name": tl.Name, "arguments": args})
		res := callTool(addr, db, time.Second, params)
		if res["isError"] == true {
			t.Fatalf("%s: %v", tl.Name, res["content"])
		}
		if len(got) != 1 || got[0] != w {
			t.Fatalf("%s hit %v, want %q", tl.Name, got, w)
		}
	}
	// fabric_call is the only tool with a body: its request must arrive intact,
	// not re-encoded into a string or dropped.
	if !strings.Contains(string(lastBody), `"request":{"text":"hi"}`) {
		t.Fatalf("fabric_call sent %s, which does not carry the request as JSON", lastBody)
	}
	if !strings.Contains(string(lastBody), `"idempotency_key":"client/run/tool-1"`) {
		t.Fatalf("fabric_call sent %s, which drops the retry identity", lastBody)
	}
	if res := callTool(addr, db, time.Second, []byte(`{"name":"fabric_nope","arguments":{}}`)); res["isError"] != true {
		t.Fatal("an unknown tool name was dispatched somewhere instead of refused")
	}
}

// A JSON-RPC notification carries no id and must not be answered. Answering one
// leaves the client matching a response to a request it never made, which
// desynchronises every reply after it.
func TestNotificationsAreNotAnswered(t *testing.T) {
	for _, method := range []string{"notifications/initialized", "notifications/cancelled", "tools/list"} {
		req := rpcRequest{JSONRPC: "2.0", Method: method}
		if _, notify := dispatch("127.0.0.1:1", "/nonexistent/fabric.db", time.Second, req); !notify {
			t.Fatalf("%s with no id was answered", method)
		}
	}
	req := rpcRequest{JSONRPC: "2.0", ID: json.RawMessage(`1`), Method: "tools/list"}
	res, notify := dispatch("127.0.0.1:1", "/nonexistent/fabric.db", time.Second, req)
	if notify {
		t.Fatal("a request with an id was treated as a notification")
	}
	if res.Error != nil {
		t.Fatalf("tools/list failed: %v", res.Error)
	}
}

// A fabric refusal — NO_WORKER, at quota, needs approval — is an answer, and it
// belongs in the tool result where the model reads it, not in a JSON-RPC error
// the client layer swallows.
func TestAFabricRefusalIsAToolResultNotAProtocolError(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusServiceUnavailable)
		w.Write([]byte(`{"error":"no worker provides probe.echo","code":"NO_WORKER"}`))
	}))
	defer srv.Close()
	params, _ := json.Marshal(map[string]any{"name": "fabric_status", "arguments": map[string]any{}})
	req := rpcRequest{JSONRPC: "2.0", ID: json.RawMessage(`1`), Method: "tools/call", Params: params}
	res, _ := dispatch(strings.TrimPrefix(srv.URL, "http://"), tokenDir(t), time.Second, req)
	if res.Error != nil {
		t.Fatalf("a NO_WORKER answer was reported as a protocol error: %v", res.Error)
	}
	m := res.Result.(map[string]any)
	if m["isError"] != true {
		t.Fatal("a NO_WORKER answer was reported as success")
	}
	if !strings.Contains(string(mustJSON(t, m["content"])), "NO_WORKER") {
		t.Fatalf("the refusal reached the model without its code: %v", m["content"])
	}
}

func mustJSON(t *testing.T, v any) []byte {
	t.Helper()
	b, err := json.Marshal(v)
	if err != nil {
		t.Fatal(err)
	}
	return b
}
