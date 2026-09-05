package agentd

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"

	"github.com/phenomenon0/agentd/facade"
	"github.com/phenomenon0/fabric"
	fabricv0 "github.com/phenomenon0/fabric/proto/fabric/v0"
	"github.com/phenomenon0/fabric/worker"
	"google.golang.org/protobuf/proto"
)

// fabricCompleter turns every model turn inside agent.run into a durable,
// resource-reserved llm.generate child task. It deliberately contains no
// backend URL or provider key: those belong to the selected LLM worker.
type fabricCompleter struct {
	model       string
	maxTokens   uint32
	temperature float32
}

var _ facade.ChatCompleter = (*fabricCompleter)(nil)

var delegateBytesWithAttrs = fabric.DelegateBytesWithAttrs

func newFabricCompleter(model string) facade.ChatCompleter {
	return &fabricCompleter{model: model, maxTokens: 4096, temperature: 0.7}
}

func (c *fabricCompleter) CompletionWithTools(ctx context.Context, messages []facade.ChatMessage, tools []facade.ToolDef) (*facade.ChatCompletionResponse, error) {
	in := &fabricv0.GenerateRequest{
		Model: c.model, MaxTokens: c.maxTokens, Temperature: c.temperature, ToolChoice: "auto",
	}
	for _, m := range messages {
		pm := &fabricv0.ChatMessage{
			Role: m.Role, Content: m.Content, ReasoningContent: m.ReasoningContent,
			Name: m.Name, ToolCallId: m.ToolCallID,
		}
		for _, tc := range m.ToolCalls {
			pm.ToolCalls = append(pm.ToolCalls, &fabricv0.ToolCall{Id: tc.ID, Type: tc.Type,
				Function: &fabricv0.FunctionCall{Name: tc.Function.Name, Arguments: tc.Function.Arguments}})
		}
		in.Messages = append(in.Messages, pm)
	}
	for _, tool := range tools {
		params, err := json.Marshal(tool.Function.Parameters)
		if err != nil {
			return nil, fmt.Errorf("agentd: encode tool %s schema: %w", tool.Function.Name, err)
		}
		in.Tools = append(in.Tools, &fabricv0.ToolDef{Type: tool.Type, Function: &fabricv0.ToolFunctionDef{
			Name: tool.Function.Name, Description: tool.Function.Description, ParametersJson: params,
		}})
	}

	wire, err := proto.MarshalOptions{Deterministic: true}.Marshal(in)
	if err != nil {
		return nil, fmt.Errorf("agentd: encode delegated model turn: %w", err)
	}
	// The request digest is stable across worker death and replay. The
	// coordinator combines it with the parent task identity, so two runs with
	// the same transcript still create different children.
	digest := sha256.Sum256(wire)
	attrs := map[string]string{}
	if c.model != "" {
		attrs["model"] = c.model
	}
	replyWire, err := delegateBytesWithAttrs(ctx, "llm.generate", wire,
		"llm-turn:"+hex.EncodeToString(digest[:]), attrs)
	if err != nil {
		if errors.Is(err, worker.ErrDependencyWaiting) {
			// AgentLoop treats facade.ErrSuspended as a checkpoint boundary and
			// leaves the run nonterminal. Preserve the worker sentinel alongside
			// it so Register can defer the fabric Block until handler cleanup,
			// rather than mistaking a child wait for human approval.
			return nil, fmt.Errorf("agentd: delegated model turn waiting: %w",
				errors.Join(facade.ErrSuspended, err))
		}
		return nil, fmt.Errorf("agentd: delegated model turn: %w", err)
	}
	var out fabricv0.GenerateReply
	if err := proto.Unmarshal(replyWire, &out); err != nil {
		return nil, fmt.Errorf("agentd: decode delegated model turn: %w", err)
	}
	return completionFromProto(&out), nil
}

func completionFromProto(out *fabricv0.GenerateReply) *facade.ChatCompletionResponse {
	resp := &facade.ChatCompletionResponse{
		ID: out.GetId(), Created: out.GetCreated(), Model: out.GetModel(),
		Usage: facade.Usage{
			PromptTokens:     int(out.GetUsage().GetPromptTokens()),
			CompletionTokens: int(out.GetUsage().GetCompletionTokens()),
			TotalTokens:      int(out.GetUsage().GetTotalTokens()),
		},
	}
	pm := out.GetMessage()
	if pm == nil {
		pm = &fabricv0.ChatMessage{Role: "assistant", Content: out.GetText()}
	}
	message := facade.ChatMessage{
		Role: pm.GetRole(), Content: pm.GetContent(), ReasoningContent: pm.GetReasoningContent(),
		Name: pm.GetName(), ToolCallID: pm.GetToolCallId(),
	}
	for _, tc := range pm.GetToolCalls() {
		message.ToolCalls = append(message.ToolCalls, facade.ToolCall{ID: tc.GetId(), Type: tc.GetType(),
			Function: facade.FunctionCall{Name: tc.GetFunction().GetName(), Arguments: tc.GetFunction().GetArguments()}})
	}
	resp.Choices = []facade.Choice{{Index: 0, Message: message, FinishReason: out.GetFinishReason()}}
	return resp
}
