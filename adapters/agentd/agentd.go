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
// Wired through C5: the read half of the RunStore (replay/dedupe/status
// lookups) reads the ledger over the bus, and an interrupted run resumes from
// it on its next attempt (isResumable/resumeRun below).
//
// ponytail (still open): the /runs AG-UI surface over the ledger and the
// approval lane that maps agentd's needs_review onto the task's blocked state
// are C6, as is the two-node gate NORTHSTAR.md makes the milestone.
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
	"github.com/phenomenon0/fabric/worker"
)

// Config carries what a run needs that the fabric cannot know: where the
// workspace lives (node-local; the D.2 mirror makes it durable as an object
// set), which LLM to call, and which tools exist.
type Config struct {
	WorkspaceRoot string
	// LLMBaseURL is a compatibility escape hatch for in-process tests and
	// standalone embedders. Leave it empty in fabric-worker: then every turn is
	// a scoped llm.generate child task and cannot bypass placement or host VRAM
	// admission.
	LLMBaseURL string
	LLMModel   string
	// LLMAPIKey keys the LLM client of a keyed-provider run. A keyed run's
	// fresh start stores the key in the secrets vault (spec C.3) before the
	// loop begins; a resumed attempt on another node restores it from the
	// vault instead of trusting this node's config (which may not have one).
	LLMAPIKey string
	MaxSteps  int
	// Tools is the static compatibility path for embedders whose tools do not
	// hold a workspace root. Built-in file tools must instead be supplied by
	// ToolFactory, because a run's actual root is the private durable child
	// created for its task below, not WorkspaceRoot's shared base directory.
	Tools []facade.Tool
	// ToolFactory is called once per task attempt, after newWorkspaceSync has
	// resolved and opened that attempt's private durable workspace. Its result
	// is used for both the loop and recovery's idempotency classification. When
	// present it takes precedence over Tools.
	ToolFactory ToolFactory
	Log         *slog.Logger

	// VaultDB is the coordinator ledger's SQLite path when a run in fabric
	// (ledger) mode keeps its secrets in the coordinator store's run_secrets
	// table instead of agentd's local SQLite (spec C.3). The vault is reached
	// through a second pool over that file — honest for the in-process /
	// shared-ledger topologies this gate runs; a worker on a remote host
	// cannot open the coordinator's file (the bus secrets lane that would
	// allow it does not exist yet — see the wave-2 report). Empty on nodes
	// whose runs keep no vault (local unkeyed runs are unchanged).
	VaultDB string
	// VaultWrapKey is the vault's wrapping-key material (spec C.2.3). When
	// nil, AGENTD_WRAP_KEY / AGENTD_WRAP_KEY_FILE (the deployment channel
	// agentd standalone reads) are consulted; empty material disables the
	// vault and a keyed start fails closed.
	VaultWrapKey []byte
}

// ToolFactory builds the tools for one agent.run attempt. workspaceRoot is
// always the private root owned by that run, never Config.WorkspaceRoot's
// shared worker base directory.
type ToolFactory func(workspaceRoot string) ([]facade.Tool, error)

func (c Config) toolsForWorkspace(workspaceRoot string) ([]facade.Tool, error) {
	if c.ToolFactory != nil {
		return c.ToolFactory(workspaceRoot)
	}
	return c.Tools, nil
}

// Register advertises `agent.run` on this node. The capability is idempotent
// (§17 row 5): re-running the handler (a resume) is safe because the journal
// dedupes steps — exactly-once lives at the step/tool level, and a *specific*
// interrupted non-idempotent tool parks the run in blocked as agentd's own
// decision, not fabric's task-level auto-block.
// Cap is the one name this adapter serves. It is a constant so BLUEPRINT
// §15's table can be checked against it (cmd/fabric-worker's drift test)
// rather than trusted.
const Cap = "agent.run"

func Register(ctx context.Context, f *fabric.Fabric, cfg Config) error {
	log := cfg.Log
	if log == nil {
		log = slog.Default()
	}
	// Fail closed before the advert exists. agent.run must not be advertised on
	// a platform whose durable workspace gate is unverified (grand-plan Phase
	// 3): an unsupported node would otherwise take Assigns whose every attempt
	// fails at run time. The root is the other half of the same statement — a
	// worker that cannot name where a run's file tools may act must not
	// advertise that it can run them.
	if cfg.WorkspaceRoot == "" {
		return fmt.Errorf("agentd: WorkspaceRoot is required (the root a run's file tools are jailed to)")
	}
	if err := workspaceGateAvailable(); err != nil {
		return err
	}
	return fabric.Provide[*fabricv0.RunRequest, *fabricv0.RunReply](f, fabric.Capability{
		Name:       Cap,
		Idempotent: true,
		Attrs:      map[string]string{"runtime": "agentd"},
		Delegates:  []string{"llm.generate"},
		// The typed continuation marker: agent.run replays from the run's
		// ledger (isResumable/resumeRun above), which is exactly the contract
		// §5 requires of a handler allowed to park on a delegated child. The
		// marker, not the capability name, is what worker and scheduler gate
		// dependency parking on. Cancellation stays on the default policy
		// (detach): cancelling an agent.run task ends the run's wait but leaves
		// its delegated children running, which is the deployment choice this
		// adapter documents.
		Resumable: true,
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

		// D.2 workspace object-set: the sync that makes the workspace durable
		// (mirror on write, materialize on resume) rides this attempt. Its
		// seed read is the same journal read GetRunInfo just made, so it can
		// only fail if the ledger itself is unreadable — a run that cannot
		// know its durable workspace state must not start.
		ws, err := newWorkspaceSync(runCtx, f, taskID, cfg.WorkspaceRoot, log)
		if err != nil {
			return nil, err
		}
		defer ws.close()
		// Build root-bound tools only after the attempt's durable workspace is
		// known. In particular, facade.Builtins captures this root in its file
		// tools, so constructing it from cfg.WorkspaceRoot would let every run
		// operate on the worker's shared base directory.
		tools, err := cfg.toolsForWorkspace(ws.root)
		if err != nil {
			return nil, fmt.Errorf("agentd: tools for workspace %s: %w", ws.root, err)
		}

		// C.3 secrets vault: a second pool over the coordinator ledger when
		// this node can reach it and the attempt may need it — a keyed fresh
		// start writes the run's key, a resume reads it back. Opened per
		// attempt, closed when the attempt ends; the vault rows themselves
		// outlive the pool. Nil when no coordinator vault is configured (the
		// local-unkeyed world is unchanged).
		needVault := cfg.LLMAPIKey != "" || isResumable(info)
		var vault *coordinatorVault
		if needVault {
			vault, err = openAttemptVault(cfg)
			if err != nil {
				return nil, err
			}
			if vault != nil {
				defer vault.Close()
			}
		}

		if isResumable(info) {
			res, err := resumeRun(runCtx, store, cfg, tools, ws, vault, in, maxSteps, taskID, info, log)
			if err != nil {
				return nil, err
			}
			return runReply(res), nil
		}

		// Fresh start. A keyed run stores its key in the vault BEFORE the loop
		// begins (spec C.2.4's capture-at-start moved to the ledger half): a
		// key that cannot be made durable must not let the run start, or a
		// resumed attempt would find a keyed run with no recoverable key.
		apiKey := cfg.LLMAPIKey
		if apiKey != "" {
			if vault == nil {
				return nil, fmt.Errorf("agentd: keyed run %s but no ledger vault configured "+
					"(set Config.VaultDB; the run's key must be durable to resume)", taskID)
			}
			if err := vault.SaveSecret(runCtx, facade.RunID(taskID), facade.VaultKeyLLMAPIKey, apiKey); err != nil {
				return nil, fmt.Errorf("agentd: store run secret for %s: %w", taskID, err)
			}
		}
		model := in.GetModel()
		if model == "" {
			model = cfg.LLMModel
		}
		loop, err := facade.NewAgentLoop(facade.AgentLoopConfig{
			WorkspaceRoot: ws.root,
			LLM: facade.LLMClientConfig{
				BaseURL: cfg.LLMBaseURL, Model: model, APIKey: apiKey, Timeout: 60 * time.Second,
			},
			Completer:              completerFor(cfg, model),
			Mode:                   facade.ModeAuto,
			MaxSteps:               maxSteps,
			StepTimeout:            2 * time.Minute,
			CheckpointStepInterval: 1, // advisory; LedgerStore drops snapshots
			Tools:                  facade.NewRegistry(tools...),
			WorkspaceSync:          ws.sync, // D.2: make the workspace durable with the run
		}, store)
		if err != nil {
			return nil, err
		}
		res, err := loop.RunWithID(runCtx, in.GetPrompt(), facade.RunID(taskID))
		if err != nil {
			if errors.Is(err, facade.ErrSuspended) {
				if errors.Is(err, worker.ErrDependencyWaiting) {
					return nil, worker.ErrDependencyWaiting
				}
				return nil, parkSuspendedRun(runCtx, store, taskID)
			}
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
			"steps", res.StepsUsed, "tools", res.ToolsCalled, "error", redactJournalText(res.Error))
		return runReply(res), nil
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

// parked is the run statuses that mean "this run is waiting on a person", which
// is what RequireApproval maps onto the task's blocked state. Same two members
// isResumable treats as resumable — a parked run IS resumable, once answered.
func parked(st facade.RunStatus) bool {
	return st == facade.RunStatus("needs_review") || st == facade.RunStatus("awaiting_approval")
}

// resumeRun drives the ledger-backed recovery: classify the interrupted
// attempt's tools from the journal, park non-idempotent interruptions for the
// human, and resume the loop where the journal says it was. Returns the final
// run result.
//
// D.2/C.3 hook in: recovery's analyze (the journal replay decision) runs
// first; then, inside the run handler and under the survivor's lease, the
// durable workspace is materialized (the files the previous attempt's
// manifests name — after replay decided what will re-run, before the loop
// acts) and a keyed run's LLM key is restored from the ledger vault into the
// rebuilt LLM client. Only then does the loop resume.
func resumeRun(runCtx context.Context, store *LedgerStore, cfg Config, tools []facade.Tool, ws *workspaceSync, vault *coordinatorVault, in *fabricv0.RunRequest, maxSteps int, taskID string, info *facade.RunInfo, log *slog.Logger) (*facade.RunResult, error) {
	// The recovery classifies interrupted tools by idempotency from ITS tool
	// registry — an empty registry reads as "everything non-idempotent" and
	// every interruption would park in needs_review instead of being re-run.
	rc := facade.DefaultRecoveryConfig()
	rc.Tools = facade.NewRegistry(tools...)
	rs := facade.NewRecoveryService(store,
		facade.NewCheckpointManager(store, facade.DefaultCheckpointConfig()), rc)

	// This attempt IS the human's answer. A run whose journal already says
	// needs_review parked on an earlier attempt, and the only way its task left
	// blocked is fabric.Resume (Reject finalizes it instead, and the reaper
	// cannot move a row with no lease) — so a parked run that is running again
	// has been approved, and re-parking it would ask the same question forever.
	//
	// FailInterruptedTools is agentd's own resolution of needs_review and the
	// only one: it journals TOOL_CALL_FAILED for each interrupted
	// non-idempotent tool under that tool's dedupe key, so the replay below
	// reads it as failed and never re-runs it (Invariant XII — the human
	// approved continuing the run, not repeating a half-done reboot), and the
	// loop goes on with the failure in its context.
	if parked(info.Status) {
		retired, err := rs.FailInterruptedTools(runCtx, facade.RunID(taskID))
		if err != nil {
			return nil, fmt.Errorf("agentd: resolving the review of %s: %w", taskID, err)
		}
		log.Info("agentd review resolved by approval", "task", taskID, "not_rerun", retired)
	}

	var final *facade.RunResult
	rs.SetRunHandler(func(ctx context.Context, id facade.RunID, snap *facade.Snapshot, _ uint64) error {
		// D.2.3: materialize the previous attempt's durable workspace before
		// the loop acts. Runs under this attempt's lease; a run with no
		// MANIFEST row yet leaves the workspace alone.
		if err := ws.materialize(ctx); err != nil {
			return fmt.Errorf("resume %s: %w", id, err)
		}
		// C.3: a keyed run restores its key from the ledger vault (spec
		// C.2.5); a revoked key refuses the attempt with a clear error, never
		// an auth retry; an absent row (local backends) resumes key-less.
		apiKey := cfg.LLMAPIKey
		if vault != nil {
			restored, err := restoreRunSecret(ctx, vault, id)
			if err != nil {
				return fmt.Errorf("resume %s: %w", id, err)
			}
			if restored != nil {
				apiKey = *restored
			}
		}
		model := in.GetModel()
		if model == "" {
			model = cfg.LLMModel
		}
		loop, err := facade.NewAgentLoop(facade.AgentLoopConfig{
			WorkspaceRoot: ws.root,
			LLM: facade.LLMClientConfig{
				BaseURL: cfg.LLMBaseURL, Model: model, APIKey: apiKey, Timeout: 60 * time.Second,
			},
			Completer:              completerFor(cfg, model),
			Mode:                   facade.ModeAuto,
			MaxSteps:               maxSteps,
			StepTimeout:            2 * time.Minute,
			CheckpointStepInterval: 1, // advisory; LedgerStore drops snapshots
			Tools:                  facade.NewRegistry(tools...),
			WorkspaceSync:          ws.sync, // D.2: keep the workspace durable through the resume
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
		if errors.Is(err, facade.ErrSuspended) {
			if errors.Is(err, worker.ErrDependencyWaiting) {
				return nil, worker.ErrDependencyWaiting
			}
			return nil, parkSuspendedRun(runCtx, store, taskID)
		}
		return nil, err
	}
	if final == nil {
		// The recovery ran and produced no result: it parked the run rather
		// than resuming it — an interrupted tool its registry says is not
		// idempotent, which agentd records as needs_review in the journal
		// (LedgerStore.SetRunStatus). That is agentd's decision about a step;
		// §14's blocked is the fabric's word for the same thing at task level,
		// and until the two are joined a re-placement resumes, parks and
		// returns an error again on every attempt until max_attempts — the
		// human is never asked, and the run fails for having needed them.
		//
		// RequireApproval is the join: the task parks, the reservation is
		// released, and one Resume sends the run back to a fresh lease where
		// the journal replays the steps that already happened.
		info, ierr := store.GetRunInfo(runCtx, facade.RunID(taskID))
		if ierr == nil && parked(info.Status) {
			return nil, parkSuspendedRun(runCtx, store, taskID)
		}
		return nil, fmt.Errorf("agentd: resume of %s produced no result (parked for review?)", taskID)
	}
	log.Info("agentd resume", "task", taskID, "success", final.Success,
		"steps", final.StepsUsed, "tools", final.ToolsCalled, "error", redactJournalText(final.Error))
	return final, nil
}

// parkSuspendedRun joins agentd's durable approval state to fabric's blocked
// task state. ErrSuspended means the agent journal has checkpointed a run and
// deliberately ended this attempt; returning worker.ErrParked alone would
// release local resources while leaving the coordinator row leased until its
// timeout, where the reaper would incorrectly treat approval as a crash.
func parkSuspendedRun(runCtx context.Context, store *LedgerStore, taskID string) error {
	info, err := store.GetRunInfo(runCtx, facade.RunID(taskID))
	if err != nil {
		return fmt.Errorf("agentd: read suspended run %s: %w", taskID, err)
	}
	reason := info.WaitingReason
	if reason == "" {
		reason = string(info.Status)
	}
	if info.LastError != "" {
		reason += ": " + info.LastError
	}
	return fabric.RequireApproval(runCtx, "agentd "+reason)
}

func completerFor(cfg Config, model string) facade.ChatCompleter {
	if cfg.LLMBaseURL != "" {
		return nil
	}
	return newFabricCompleter(model)
}

// runReply is an egress boundary as well as the ledger is a persistence
// boundary. A completed tool/LLM transcript can surface in Output, so never
// re-publish the in-memory unredacted value on the capability reply.
func runReply(res *facade.RunResult) *fabricv0.RunReply {
	return &fabricv0.RunReply{
		Summary: redactJournalText(res.Output),
		Steps:   uint32(res.StepsUsed),
		Status:  statusOf(res),
	}
}

// restoreRunSecret is the C.3 vault half of a resume (agentd's server does
// the same against its own SQLite vault): a live row injects the stored key, a
// revoked row refuses the attempt (the key must be re-stored by a fresh
// attempt), an absent row means the run was never keyed.
func restoreRunSecret(ctx context.Context, vault *coordinatorVault, runID facade.RunID) (*string, error) {
	switch st, err := vault.SecretState(ctx, runID, facade.VaultKeyLLMAPIKey); {
	case err != nil:
		return nil, fmt.Errorf("read secrets vault: %w", err)
	case st == facade.SecretRevoked:
		return nil, fmt.Errorf("resume refused: %s was revoked (re-store the key to start a fresh attempt)", facade.VaultKeyLLMAPIKey)
	case st == facade.SecretLive:
		secrets, err := vault.LoadSecrets(ctx, runID)
		if err != nil {
			return nil, fmt.Errorf("load secrets vault: %w", err)
		}
		key, ok := secrets[facade.VaultKeyLLMAPIKey]
		if !ok {
			return nil, fmt.Errorf("secrets vault: %s row live but absent from LoadSecrets", facade.VaultKeyLLMAPIKey)
		}
		return &key, nil
	}
	return nil, nil
}

// openAttemptVault opens the C.3 ledger vault for one attempt when the node
// is configured with a vault home: nil when VaultDB is empty (no coordinator
// vault to reach — local unkeyed runs are unchanged), a crypto-enabled vault
// when wrap material is available, and a crypto-disabled vault otherwise
// (SaveSecret fails closed; a keyed run cannot start — agentd's
// fail-closed-when-needed semantics).
func openAttemptVault(cfg Config) (*coordinatorVault, error) {
	if cfg.VaultDB == "" {
		return nil, nil
	}
	key := cfg.VaultWrapKey
	if len(key) == 0 {
		key = vaultWrapKeyFromEnv()
	}
	return openCoordinatorVault(cfg.VaultDB, key)
}

func statusOf(res *facade.RunResult) string {
	if res.Success {
		return "completed"
	}
	return "failed"
}
