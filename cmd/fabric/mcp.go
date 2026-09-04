package main

// mcp.go is §22's third rendering: the same six verbs, spoken over stdio
// JSON-RPC so an agent's own client can reach them.
//
// Six fixed tools, never one per capability. The capability set is a fact
// about the hardware and it changes on a 15 s heartbeat (bus.WorkerTTL), so a
// manifest with one tool per capability would be stale within a heartbeat and
// wrong on every reconnect. Six tools whose *data* is live cannot drift — and
// fabric_ls plus fabric_describe are how the client learns what the arguments
// mean, at the moment it asks, from the advert itself.
//
// Every tool is an HTTP request to fabricd rather than a second read path.
// Reading the ledger directly would work for four of them and not for call,
// and two transports for one surface is exactly the split §17's adapter table
// spent a phase demonstrating nobody keeps in sync.

import (
	"bufio"
	"encoding/json"
	"fmt"
	"io"
	"net/url"
	"os"
	"strings"
	"time"
)

const mcpProtocol = "2025-06-18"

type rpcRequest struct {
	JSONRPC string          `json:"jsonrpc"`
	ID      json.RawMessage `json:"id"`
	Method  string          `json:"method"`
	Params  json.RawMessage `json:"params"`
}

type rpcError struct {
	Code    int    `json:"code"`
	Message string `json:"message"`
}

type rpcResponse struct {
	JSONRPC string          `json:"jsonrpc"`
	ID      json.RawMessage `json:"id"`
	Result  any             `json:"result,omitempty"`
	Error   *rpcError       `json:"error,omitempty"`
}

// tool is one entry in tools/list. Schemas are hand-written here and only here
// — they describe the six verbs, which are fixed, not the capabilities, which
// are not.
type tool struct {
	Name        string         `json:"name"`
	Description string         `json:"description"`
	InputSchema map[string]any `json:"inputSchema"`
}

func obj(props map[string]any, required ...string) map[string]any {
	s := map[string]any{"type": "object", "properties": props}
	if len(required) > 0 {
		s["required"] = required
	}
	return s
}

func str(desc string) map[string]any { return map[string]any{"type": "string", "description": desc} }

var attrsProp = map[string]any{
	"type":                 "object",
	"additionalProperties": map[string]any{"type": "string"},
	"description":          "constrain which provider answers, e.g. {\"model\":\"qwen3.6\"}; the values come from fabric_ls",
}

func mcpTools() []tool {
	return []tool{
		{"fabric_status",
			"The whole cell in one read: live workers and their headroom, every capability on offer, queue depths, and anything parked waiting for a human. Start here.",
			obj(nil)},
		{"fabric_ls",
			"Every capability callable right now, with its risk classification and the attribute sets (models, endpoints) each is offered under.",
			obj(nil)},
		{"fabric_describe",
			"One capability in full: its request and reply proto types, what it reserves, what it costs, whether it needs human approval, and where it would run.",
			obj(map[string]any{
				"capability": str("the capability name, from fabric_ls"),
				"attrs":      attrsProp,
				"queue":      str("queue to score against; default interactive"),
			}, "capability")},
		{"fabric_explain",
			"Dry run. Where this capability would be placed right now and, for every live worker that would refuse it, which filter said no. Reserves nothing and runs nothing.",
			obj(map[string]any{
				"capability": str("the capability name, from fabric_ls"),
				"attrs":      attrsProp,
				"queue":      str("queue to score against; default interactive"),
			}, "capability")},
		{"fabric_call",
			"Invoke a capability. request is JSON matching the request type fabric_describe reports. A capability that needs human approval is submitted and parked — it returns a task id and the approve command, and nothing runs until a human answers. Supply idempotency_key when a caller may retry.",
			obj(map[string]any{
				"capability":      str("the capability name, from fabric_ls"),
				"request":         map[string]any{"description": "the request, shaped by the capability's request type"},
				"attrs":           attrsProp,
				"queue":           str("queue to submit to; default interactive"),
				"timeout_ms":      map[string]any{"type": "integer", "description": "how long to wait for a reply"},
				"idempotency_key": str("stable caller key; retries with the same key return the original task"),
			}, "capability", "request")},
		{"fabric_task",
			"Why a task is where it is: its state, attempt count, the worker holding it, and the admission, budget or approval reason keeping it there. Use it on the task id fabric_call returns for a parked task.",
			obj(map[string]any{"task_id": str("the id fabric_call returned")}, "task_id")},
	}
}

// mcpCmd serves the stdio loop until EOF.
func mcpCmd(httpAddr, db string, timeout time.Duration) error {
	in := bufio.NewScanner(os.Stdin)
	in.Buffer(make([]byte, 0, 64*1024), 16*1024*1024)
	out := json.NewEncoder(os.Stdout)
	for in.Scan() {
		line := in.Bytes()
		if len(line) == 0 {
			continue
		}
		var req rpcRequest
		if err := json.Unmarshal(line, &req); err != nil {
			continue
		}
		res, notify := dispatch(httpAddr, db, timeout, req)
		if notify {
			// A JSON-RPC notification has no id and must not be answered.
			// Answering one is how a client ends up waiting on a response to
			// a message it never asked a question with.
			continue
		}
		if err := out.Encode(res); err != nil {
			return err
		}
	}
	if err := in.Err(); err != nil && err != io.EOF {
		return err
	}
	return nil
}

func dispatch(httpAddr, db string, timeout time.Duration, req rpcRequest) (rpcResponse, bool) {
	res := rpcResponse{JSONRPC: "2.0", ID: req.ID}
	switch req.Method {
	case "initialize":
		res.Result = map[string]any{
			"protocolVersion": mcpProtocol,
			"capabilities":    map[string]any{"tools": map[string]any{}, "resources": map[string]any{}},
			"serverInfo":      map[string]any{"name": "fabric", "version": "0"},
		}
	case "ping":
		res.Result = map[string]any{}
	case "tools/list":
		res.Result = map[string]any{"tools": mcpTools()}
	case "resources/list":
		res.Result = map[string]any{"resources": []map[string]any{{
			"uri":  "fabric://capabilities",
			"name": "capabilities",
			// Read at request time, never cached: the fleet moves.
			"description": "every capability the fleet offers right now, as of the moment this is read",
			"mimeType":    "application/json",
		}}}
	case "resources/read":
		var p struct {
			URI string `json:"uri"`
		}
		_ = json.Unmarshal(req.Params, &p)
		if p.URI != "fabric://capabilities" {
			res.Error = &rpcError{Code: -32602, Message: "no such resource: " + p.URI}
			break
		}
		var caps json.RawMessage
		if err := get(httpAddr, db, "/capabilities", timeout, &caps); err != nil {
			res.Error = &rpcError{Code: -32603, Message: err.Error()}
			break
		}
		res.Result = map[string]any{"contents": []map[string]any{{
			"uri": p.URI, "mimeType": "application/json", "text": string(caps),
		}}}
	case "tools/call":
		res.Result = callTool(httpAddr, db, timeout, req.Params)
	default:
		if len(req.ID) == 0 {
			return res, true
		}
		res.Error = &rpcError{Code: -32601, Message: "unknown method " + req.Method}
	}
	if len(req.ID) == 0 {
		return res, true
	}
	return res, false
}

// callTool returns an MCP tool result. A fabric error is reported as isError
// with the text, not as a JSON-RPC error: the call was well-formed and the
// answer — NO_WORKER, at quota, needs approval — is the useful part.
func callTool(httpAddr, db string, timeout time.Duration, params json.RawMessage) map[string]any {
	var p struct {
		Name string `json:"name"`
		Args struct {
			Capability     string            `json:"capability"`
			Attrs          map[string]string `json:"attrs"`
			Queue          string            `json:"queue"`
			Request        json.RawMessage   `json:"request"`
			TimeoutMS      int               `json:"timeout_ms"`
			TaskID         string            `json:"task_id"`
			IdempotencyKey string            `json:"idempotency_key"`
		} `json:"arguments"`
	}
	if err := json.Unmarshal(params, &p); err != nil {
		return toolResult("", err)
	}
	var body json.RawMessage
	var err error
	switch p.Name {
	case "fabric_status":
		err = get(httpAddr, db, "/status", timeout, &body)
	case "fabric_ls":
		err = get(httpAddr, db, "/capabilities", timeout, &body)
	case "fabric_describe":
		err = get(httpAddr, db, "/capabilities/"+p.Args.Capability+query(p.Args.Attrs, p.Args.Queue), timeout, &body)
	case "fabric_explain":
		err = get(httpAddr, db, "/capabilities/"+p.Args.Capability+"/explain"+query(p.Args.Attrs, p.Args.Queue), timeout, &body)
	case "fabric_task":
		err = get(httpAddr, db, "/tasks/"+p.Args.TaskID, timeout, &body)
	case "fabric_call":
		wait := timeout
		if p.Args.TimeoutMS > 0 {
			wait = time.Duration(p.Args.TimeoutMS) * time.Millisecond
		}
		req, _ := json.Marshal(map[string]any{
			"capability": p.Args.Capability, "attrs": p.Args.Attrs, "queue": p.Args.Queue,
			"request": p.Args.Request, "timeout_ms": wait.Milliseconds(),
			"idempotency_key": p.Args.IdempotencyKey,
		})
		err = post(httpAddr, db, "/call", req, wait+15*time.Second, &body)
	default:
		err = fmt.Errorf("unknown tool %q", p.Name)
	}
	return toolResult(string(body), err)
}

func toolResult(text string, err error) map[string]any {
	if err != nil {
		if strings.TrimSpace(text) != "" {
			return map[string]any{
				"isError": true,
				"content": []map[string]any{{"type": "text", "text": text}},
			}
		}
		return map[string]any{
			"isError": true,
			"content": []map[string]any{{"type": "text", "text": err.Error()}},
		}
	}
	return map[string]any{"content": []map[string]any{{"type": "text", "text": text}}}
}

func query(attrs map[string]string, queue string) string {
	q := ""
	sep := "?"
	for k, v := range attrs {
		q += sep + "attr=" + url.QueryEscape(k+"="+v)
		sep = "&"
	}
	if queue != "" {
		q += sep + "queue=" + url.QueryEscape(queue)
	}
	return q
}
