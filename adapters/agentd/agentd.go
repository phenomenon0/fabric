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
	"errors"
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

		// Fresh or resume? A task that was re-placed after a node died carries
		// a journal that started but never ended — RUN_STARTED without a
		// terminal event. That attempt must resume from the ledger, never start
		// the run over (which would re-call the model and re-run tools).
		info, err := store.GetRunInfo(runCtx, facade.RunID(taskID))
		if err != nil {
			return nil, err
		}
		if isResumable(info) {
			res, err := resumeRun(runCtx, store, cfg, in, maxSteps, taskID, log)
			if err != nil {
				return nil, err
			}
			return &fabricv0.RunReply{
				Summary: res.Output, Steps: uint32(res.StepsUsed), Status: statusOf(res),
			}, nil
		}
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
			// A lost lease is an interruption, not a failure: the attempt was
			// re-placed and the resume will replay from the ledger. Report it
			// retryable so a FAIL that lands before the re-lease sends the task
			// back through admission instead of finalizing it.
			if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
				return nil, &fabric.Error{Code: fabric.ErrWorkerLost.Code,
					Message: "agentd run interrupted; the attempt was re-placed", Retryable: true}
			}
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

// isResumable is the fresh-vs-resume decision: the run started (a RUN_STARTED
// is in the journal) and never ended (no terminal event). A fresh task's
// journal is empty and derives as queued.
func isResumable(info *facade.RunInfo) bool {
	switch info.Status {
	case facade.RunStatus("running"), facade.RunStatus("queued"):
		return info.LastSeq > 0
	case facade.RunStatus("needs_review"), facade.RunStatus("awaiting_approval"):
		return true
	}
	return false
}

// resumeRun drives the ledger-backed recovery: classify the interrupted
// attempt's tools from the journal, park non-idempotent interruptions for the
// human, and resume the loop where the journal says it was. Returns the final
// run result.
func resumeRun(runCtx context.Context, store *LedgerStore, cfg Config, in *fabricv0.RunRequest, maxSteps int, taskID string, log *slog.Logger) (*facade.RunResult, error) {
	// The recovery classifies interrupted tools by idempotency from ITS tool
	// registry — an empty registry reads as "everything non-idempotent" and
	// every interruption would park in needs_review instead of being re-run.
	rc := facade.DefaultRecoveryConfig()
	rc.Tools = facade.NewRegistry(cfg.Tools...)
	rs := facade.NewRecoveryService(store,
		facade.NewCheckpointManager(store, facade.DefaultCheckpointConfig()), rc)
	var final *facade.RunResult
	rs.SetRunHandler(func(ctx context.Context, id facade.RunID, snap *facade.Snapshot, _ uint64) error {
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
			return err
		}
		res, err := loop.Resume(ctx, id, snap)
		if err == nil {
			final = res
		}
		return err
	})
	if err := rs.RecoverNow(runCtx, facade.RunID(taskID)); err != nil {
		return nil, err
	}
	if final == nil {
		return nil, fmt.Errorf("agentd: resume of %s produced no result (parked for review?)", taskID)
	}
	log.Info("agentd resume", "task", taskID, "success", final.Success,
		"steps", final.StepsUsed, "tools", final.ToolsCalled, "error", final.Error)
	return final, nil
}

func statusOf(res *facade.RunResult) string {
	if res.Success {
		return "completed"
	}
	return "failed"
}
