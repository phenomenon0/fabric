package openaiwire

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"

	fabricv0 "github.com/phenomenon0/fabric/proto/fabric/v0"
)

func TestChatRoundTripsAgentToolWire(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var got ChatRequest
		if err := json.NewDecoder(r.Body).Decode(&got); err != nil {
			t.Fatal(err)
		}
		if got.ToolChoice != "auto" || len(got.Tools) != 1 || got.Tools[0].Function.Name != "read_file" {
			t.Fatalf("tool definition lost: %#v", got)
		}
		if len(got.Messages) != 2 || got.Messages[1].ToolCallID != "call-old" {
			t.Fatalf("tool result message lost: %#v", got.Messages)
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"id":"chat-1","created":7,"model":"weights.gguf","choices":[{"message":{"role":"assistant","content":"","reasoning_content":"plan","tool_calls":[{"id":"call-1","type":"function","function":{"name":"read_file","arguments":"{\"path\":\"a.txt\"}"}}]},"finish_reason":"tool_calls"}],"usage":{"prompt_tokens":9,"completion_tokens":3,"total_tokens":12}}`))
	}))
	defer server.Close()

	out, err := Chat(context.Background(), server.Client(), server.URL, "qwen", &fabricv0.GenerateRequest{
		Messages: []*fabricv0.ChatMessage{
			{Role: "user", Content: "read it"},
			{Role: "tool", Content: "old", ToolCallId: "call-old"},
		},
		Tools: []*fabricv0.ToolDef{{Type: "function", Function: &fabricv0.ToolFunctionDef{
			Name: "read_file", ParametersJson: []byte(`{"type":"object"}`),
		}}},
		ToolChoice: "auto",
	})
	if err != nil {
		t.Fatal(err)
	}
	if out.GetModel() != "qwen" || out.GetFinishReason() != "tool_calls" || out.GetId() != "chat-1" {
		t.Fatalf("reply identity lost: %#v", out)
	}
	if out.GetMessage().GetReasoningContent() != "plan" || len(out.GetMessage().GetToolCalls()) != 1 {
		t.Fatalf("assistant tool wire lost: %#v", out.GetMessage())
	}
	if out.GetUsage().GetTotalTokens() != 12 {
		t.Fatalf("usage lost: %#v", out.GetUsage())
	}
}
