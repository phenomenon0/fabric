// Package agentd is BLUEPRINT §17 row 5's adapter: it hosts an agentd runtime
// inside a fabric worker. One `agent.run` task IS one run; the run's journal
// is the task's task_events ledger (NORTHSTAR.md single truth), written
// through the fence by LedgerStore, and the loop's lease calls answer "yes,
// we hold the task lease" because the task lease IS the run lease.
//
// This is the §15.1 "in-process (same binary)" shape: the same code runs
// against Bus: InProcess() and against a two-node cell — the fabric is the
// only thing that changes between the two.
//
// ponytail (C3 v1): the read half of the RunStore (replay/dedupe/status
// lookups) and the resume path are not wired yet — a run here runs to
// completion in one attempt. The four resume/approval milestone tests land
// with the read lane in C4.
package agentd

import (
	"context"
	"fmt"
	"log/slog"
	"time"

	"github.com/phenomenon0/agentd/facade"
	"github.com/phenomenon0/fabric"
	fabricv0 "github.com/phenomenon0/fabric/proto/fabric/v0"
)

// Config carries what a run needs that the fabric cannot know: where the
// workspace lives (node-local; shared/replicated storage is the §17-row-5
// precondition for a resumed run), which LLM to call, and which tools exist.
type Config struct {
	WorkspaceRoot string
	LLMBaseURL    string
	LLMModel      string
	MaxSteps      int
	Tools         []facade.Tool
	Log           *slog.Logger
}

// Register advertises `agent.run` on this node. The capability is idempotent
// (§17 row 5): re-running the handler (a resume) is safe because the journal
// dedupes steps — exactly-once lives at the step/tool level, and a *specific*
// interrupted non-idempotent tool parks the run in blocked as agentd's own
// decision, not fabric's task-level auto-block.
func Register(ctx context.Context, f *fabric.Fabric, cfg Config) error {
	log := cfg.Log
	if log == nil {
		log = slog.Default()
	}
	return fabric.Provide[*fabricv0.RunRequest, *fabricv0.RunReply](f, fabric.Capability{
		Name:       "agent.run",
		Idempotent: true,
		Attrs:      map[string]string{"runtime": "agentd"},
	}, func(runCtx context.Context, in *fabricv0.RunRequest) (*fabricv0.RunReply, error) {
		taskID := fabric.CallID(runCtx)
		if taskID == "" {
			return nil, fmt.Errorf("agentd: agent.run handler ran outside a task attempt")
		}
		maxSteps := cfg.MaxSteps
		if in.GetMaxSteps() > 0 {
			maxSteps = int(in.GetMaxSteps())
		}
		// The run IS this task; the run's journal IS the task's ledger.
		store := NewLedgerStore(runCtx, taskID)
		loop, err := facade.NewAgentLoop(facade.AgentLoopConfig{
			WorkspaceRoot: cfg.WorkspaceRoot,
			LLM: facade.LLMClientConfig{
				BaseURL: cfg.LLMBaseURL, Model: cfg.LLMModel, Timeout: 60 * time.Second,
			},
			Mode:                   facade.ModeAuto,
			MaxSteps:               maxSteps,
			StepTimeout:            2 * time.Minute,
			CheckpointStepInterval: 1, // advisory; LedgerStore drops snapshots
			Tools:                  facade.NewRegistry(cfg.Tools...),
		}, store)
		if err != nil {
			return nil, err
		}
		res, err := loop.RunWithID(runCtx, in.GetPrompt(), facade.RunID(taskID))
		if err != nil {
			return nil, err
		}
		log.Info("agentd run", "task", taskID, "success", res.Success,
			"steps", res.StepsUsed, "tools", res.ToolsCalled, "error", res.Error)
		return &fabricv0.RunReply{
			Summary: res.Output,
			Steps:   uint32(res.StepsUsed),
			Status:  statusOf(res),
		}, nil
	})
}

func statusOf(res *facade.RunResult) string {
	if res.Success {
		return "completed"
	}
	return "failed"
}
