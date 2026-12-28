package agentd

import (
	"context"
	"encoding/json"
	"errors"
	"testing"

	"github.com/phenomenon0/agentd/facade"
	fabricv0 "github.com/phenomenon0/fabric/proto/fabric/v0"
	"github.com/phenomenon0/fabric/worker"
	"google.golang.org/protobuf/proto"
)

func TestCompletionFromProtoPreservesToolCall(t *testing.T) {
	out := completionFromProto(&fabricv0.GenerateReply{
		Id: "chat-1", Model: "qwen", FinishReason: "tool_calls",
		Message: &fabricv0.ChatMessage{
			Role: "assistant", ReasoningContent: "checked",
			ToolCalls: []*fabricv0.ToolCall{{Id: "call-1", Type: "function",
				Function: &fabricv0.FunctionCall{Name: "read_file", Arguments: `{"path":"a.txt"}`}}},
		},
		Usage: &fabricv0.Usage{PromptTokens: 10, CompletionTokens: 4, TotalTokens: 14},
	})
	if out.ID != "chat-1" || out.Model != "qwen" || len(out.Choices) != 1 {
		t.Fatalf("completion identity lost: %#v", out)
	}
	choice := out.Choices[0]
	if choice.FinishReason != "tool_calls" || choice.Message.ReasoningContent != "checked" || len(choice.Message.ToolCalls) != 1 {
		t.Fatalf("tool-capable choice lost: %#v", choice)
	}
	call := choice.Message.ToolCalls[0]
	if call.ID != "call-1" || call.Function.Name != "read_file" || call.Function.Arguments != `{"path":"a.txt"}` {
		t.Fatalf("tool call changed: %#v", call)
	}
	if out.Usage.TotalTokens != 14 {
		t.Fatalf("usage changed: %#v", out.Usage)
	}
}

func TestFabricCompleterPreservesDependencySuspension(t *testing.T) {
	original := delegateBytesWithAttrs
	defer func() { delegateBytesWithAttrs = original }()
	delegateBytesWithAttrs = func(context.Context, string, []byte, string, map[string]string) ([]byte, error) {
		return nil, worker.ErrDependencyWaiting
	}
	_, err := newFabricCompleter("qwen").CompletionWithTools(context.Background(), nil, nil)
	if !errors.Is(err, facade.ErrSuspended) {
		t.Fatalf("dependency wait does not reach agentd suspension boundary: %v", err)
	}
	if !errors.Is(err, worker.ErrDependencyWaiting) {
		t.Fatalf("dependency wait lost worker sentinel: %v", err)
	}
}

func TestCompletionFromProtoSupportsLegacyTextReply(t *testing.T) {
	out := completionFromProto(&fabricv0.GenerateReply{Text: "hello", Model: "legacy"})
	if got := out.Choices[0].Message.Content; got != "hello" {
		t.Fatalf("legacy text = %q, want hello", got)
	}
}

func TestFabricCompleterDelegatesFullTurnWithModelConstraint(t *testing.T) {
	original := delegateBytesWithAttrs
	defer func() { delegateBytesWithAttrs = original }()
	delegateBytesWithAttrs = func(_ context.Context, capability string, request []byte, semanticKey string, attrs map[string]string) ([]byte, error) {
		if capability != "llm.generate" || attrs["model"] != "qwen" || semanticKey == "" {
			t.Fatalf("delegation routing = cap=%q attrs=%v key=%q", capability, attrs, semanticKey)
		}
		var in fabricv0.GenerateRequest
		if err := proto.Unmarshal(request, &in); err != nil {
			t.Fatal(err)
		}
		if in.GetModel() != "qwen" || in.GetToolChoice() != "auto" || len(in.GetTools()) != 1 {
			t.Fatalf("delegated request lost agent fields: %#v", &in)
		}
		var schema map[string]any
		if err := json.Unmarshal(in.GetTools()[0].GetFunction().GetParametersJson(), &schema); err != nil || schema["type"] != "object" {
			t.Fatalf("tool schema = %s, %v", in.GetTools()[0].GetFunction().GetParametersJson(), err)
		}
		return proto.Marshal(&fabricv0.GenerateReply{Model: "qwen", FinishReason: "tool_calls", Message: &fabricv0.ChatMessage{
			Role: "assistant", ToolCalls: []*fabricv0.ToolCall{{Id: "c1", Type: "function", Function: &fabricv0.FunctionCall{Name: "read_file", Arguments: `{}`}}},
		}})
	}

	out, err := newFabricCompleter("qwen").CompletionWithTools(context.Background(),
		[]facade.ChatMessage{{Role: "user", Content: "read"}},
		[]facade.ToolDef{{Type: "function", Function: facade.ToolFunctionDef{Name: "read_file", Parameters: map[string]any{"type": "object"}}}},
	)
	if err != nil {
		t.Fatal(err)
	}
	if len(out.Choices) != 1 || len(out.Choices[0].Message.ToolCalls) != 1 || out.Choices[0].Message.ToolCalls[0].ID != "c1" {
		t.Fatalf("delegated response lost tool call: %#v", out)
	}
}
