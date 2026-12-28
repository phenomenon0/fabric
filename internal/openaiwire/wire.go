// Package openaiwire is the OpenAI chat wire shape and the one rule every
// llm.generate adapter has to obey, in the place §18 puts code more than one
// package needs. llama-swap, mlx, vllm and ollama all speak this protocol, so a
// copy per adapter is a copy per adapter of the reasoning_content fallback, the
// usage mapping and Invariant XI's placed-model check — and those are the
// difference between "the model said nothing" and a caller that cannot tell a
// stall from a refusal.
package openaiwire

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"

	"github.com/phenomenon0/fabric"
	fabricv0 "github.com/phenomenon0/fabric/proto/fabric/v0"
)

// ChatRequest is the POST body. Exported with the rest of the shape because
// each adapter's own test stub decodes it to assert which model was asked for,
// and a stub that redeclares the struct is the copy this package exists to
// remove.
type ChatRequest struct {
	Model       string        `json:"model"`
	Messages    []ChatMessage `json:"messages"`
	MaxTokens   uint32        `json:"max_tokens,omitempty"`
	Temperature float32       `json:"temperature,omitempty"`
	Tools       []ToolDef     `json:"tools,omitempty"`
	ToolChoice  string        `json:"tool_choice,omitempty"`
}

type ChatMessage struct {
	Role       string     `json:"role"`
	Content    string     `json:"content"`
	Name       string     `json:"name,omitempty"`
	ToolCalls  []ToolCall `json:"tool_calls,omitempty"`
	ToolCallID string     `json:"tool_call_id,omitempty"`
	// Reasoning is llama.cpp's / mlx's reasoning_content, which several of this
	// fleet's models fill instead of content: a thinking model that hits
	// max_tokens mid-thought answers with an empty content and its whole
	// output here. Reading it is the difference between "the model said
	// nothing" and "the model was still thinking" — and a caller handed an
	// empty string cannot tell those apart.
	Reasoning string `json:"reasoning_content,omitempty"`
}

type FunctionCall struct {
	Name      string `json:"name"`
	Arguments string `json:"arguments"`
}

type ToolCall struct {
	ID       string       `json:"id"`
	Type     string       `json:"type"`
	Function FunctionCall `json:"function"`
}

type ToolFunctionDef struct {
	Name        string          `json:"name"`
	Description string          `json:"description,omitempty"`
	Parameters  json.RawMessage `json:"parameters"`
}

type ToolDef struct {
	Type     string          `json:"type"`
	Function ToolFunctionDef `json:"function"`
}

// chatResponse stays unexported: the stubs write their replies as JSON literals
// and only Chat ever decodes one, so exporting it would be API surface for
// nobody. ChatRequest and ChatMessage are the half the stubs really read.
type chatResponse struct {
	ID      string `json:"id"`
	Created int64  `json:"created"`
	Model   string `json:"model"`
	Choices []struct {
		Message      ChatMessage `json:"message"`
		FinishReason string      `json:"finish_reason"`
	} `json:"choices"`
	Usage struct {
		PromptTokens     uint32 `json:"prompt_tokens"`
		CompletionTokens uint32 `json:"completion_tokens"`
		TotalTokens      uint32 `json:"total_tokens"`
	} `json:"usage"`
}

// Chat posts one completion to an OpenAI-compatible server and returns §10's
// reply. The model name is the caller's, not the server's echo of it: llama.cpp
// under llama-swap answers with the GGUF path it was started with, which is not
// a name any caller can ask for again and is not the name in cap_attrs the
// attempt was reserved against (Invariant XI).
//
// Every failure is a coded fabric.Error (Invariant VIII): a transport failure or
// a 5xx is WORKER_LOST and retryable, because the backend being down or busy is
// exactly the case another attempt may survive; a 4xx is not, because asking
// again with the same body gets the same answer.
func Chat(ctx context.Context, hc *http.Client, base, model string, in *fabricv0.GenerateRequest) (*fabricv0.GenerateReply, error) {
	body := ChatRequest{Model: model, MaxTokens: in.GetMaxTokens(), Temperature: in.GetTemperature(), ToolChoice: in.GetToolChoice()}
	for _, m := range in.GetMessages() {
		wm := ChatMessage{
			Role: m.GetRole(), Content: m.GetContent(), Reasoning: m.GetReasoningContent(),
			Name: m.GetName(), ToolCallID: m.GetToolCallId(),
		}
		for _, tc := range m.GetToolCalls() {
			wm.ToolCalls = append(wm.ToolCalls, ToolCall{ID: tc.GetId(), Type: tc.GetType(), Function: FunctionCall{
				Name: tc.GetFunction().GetName(), Arguments: tc.GetFunction().GetArguments(),
			}})
		}
		body.Messages = append(body.Messages, wm)
	}
	for _, tool := range in.GetTools() {
		params := json.RawMessage(tool.GetFunction().GetParametersJson())
		if len(params) == 0 {
			params = json.RawMessage(`{}`)
		}
		body.Tools = append(body.Tools, ToolDef{Type: tool.GetType(), Function: ToolFunctionDef{
			Name: tool.GetFunction().GetName(), Description: tool.GetFunction().GetDescription(), Parameters: params,
		}})
	}
	b, err := json.Marshal(body)
	if err != nil {
		return nil, err
	}
	url := base + "/v1/chat/completions"
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, url, bytes.NewReader(b))
	if err != nil {
		return nil, err
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := hc.Do(req)
	if err != nil {
		return nil, &fabric.Error{Code: fabric.ErrWorkerLost.Code, Retryable: true,
			Message: "POST " + url + ": " + err.Error()}
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return nil, &fabric.Error{Code: fabric.ErrWorkerLost.Code,
			Retryable: resp.StatusCode >= 500,
			Message:   "POST " + url + ": " + resp.Status + ": " + readLimited(resp)}
	}
	var out chatResponse
	if err := json.NewDecoder(resp.Body).Decode(&out); err != nil {
		return nil, &fabric.Error{Code: fabric.ErrSchemaMismatch.Code,
			Message: url + " reply: " + err.Error()}
	}
	if len(out.Choices) == 0 {
		return nil, &fabric.Error{Code: fabric.ErrWorkerLost.Code, Retryable: true,
			Message: url + " returned no choices"}
	}
	choice := out.Choices[0]
	text := choice.Message.Content
	if text == "" {
		text = choice.Message.Reasoning
	}
	message := &fabricv0.ChatMessage{
		Role: choice.Message.Role, Content: choice.Message.Content, ReasoningContent: choice.Message.Reasoning,
		Name: choice.Message.Name, ToolCallId: choice.Message.ToolCallID,
	}
	for _, tc := range choice.Message.ToolCalls {
		message.ToolCalls = append(message.ToolCalls, &fabricv0.ToolCall{Id: tc.ID, Type: tc.Type,
			Function: &fabricv0.FunctionCall{Name: tc.Function.Name, Arguments: tc.Function.Arguments}})
	}
	return &fabricv0.GenerateReply{
		Text: text, Model: model, Message: message, FinishReason: choice.FinishReason, Id: out.ID, Created: out.Created,
		Usage: &fabricv0.Usage{
			PromptTokens:     out.Usage.PromptTokens,
			CompletionTokens: out.Usage.CompletionTokens,
			TotalTokens:      out.Usage.TotalTokens,
		},
	}, nil
}

// Model is the rule §16's Invariant XI turns on, shared by every llm.generate
// adapter: the instance placement chose wins over the one the body names.
//
// The fabric advertises one capability per model and §8 scored, filtered and
// reserved VRAM for exactly one of them (Assign.cap_attrs). Running a different
// model than the one that was priced spends weights the reservation never
// covered — the 30 GiB-against-4 GiB case — so a request that disagrees is
// refused rather than quietly honoured. fallback is what an unplaced call (a
// `Do`, which has no reservation) gets: the adapter's own cheapest answer.
func Model(ctx context.Context, requested, fallback string) (string, error) {
	if placed := fabric.Placed(ctx)["model"]; placed != "" {
		if requested != "" && requested != placed {
			return "", &fabric.Error{Code: fabric.ErrSchemaMismatch.Code,
				Message: "llm.generate: request asks for " + requested + " but placement reserved VRAM for " + placed,
				Hint:    "constrain the submit to model=" + requested + " so placement can pick that instance"}
		}
		return placed, nil
	}
	if requested != "" {
		return requested, nil
	}
	return fallback, nil
}

// readLimited is the first 512 bytes of an error body, so a proxy that answers
// HTML does not put a page in the task's error_json. One Read is not the first
// 512 bytes — a chunked body can hand back ten — and an error message truncated
// to whatever the first packet held is how a diagnosis gets lost.
func readLimited(resp *http.Response) string {
	b, _ := io.ReadAll(io.LimitReader(resp.Body, 512))
	return string(bytes.TrimSpace(b))
}
