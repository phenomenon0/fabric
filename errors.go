package fabric

import (
	"github.com/phenomenon0/fabric/internal/apierror"
	fabricv0 "github.com/phenomenon0/fabric/proto/fabric/v0"
)

// §4.2's vocabulary is defined in internal/apierror and re-exported here, which
// is the name callers use. Aliases and not wrappers: an *Error raised inside
// cell, worker or sched is the same type a caller matches with errors.As, and
// one copy of the sentinels means errors.Is keeps working across the boundary.
type Error = apierror.Error

var (
	ErrLeaseLost                = apierror.ErrLeaseLost
	ErrAdmissionRejected        = apierror.ErrAdmissionRejected
	ErrNoWorker                 = apierror.ErrNoWorker
	ErrWorkerLost               = apierror.ErrWorkerLost
	ErrTimeout                  = apierror.ErrTimeout
	ErrCancelled                = apierror.ErrCancelled
	ErrBlocked                  = apierror.ErrBlocked
	ErrSchemaMismatch           = apierror.ErrSchemaMismatch
	ErrInterruptedNonIdempotent = apierror.ErrInterruptedNonIdempotent
	ErrBudgetExceeded           = apierror.ErrBudgetExceeded
	ErrUnauthorized             = apierror.ErrUnauthorized
	ErrStaleCoordinator         = apierror.ErrStaleCoordinator
	ErrNotFound                 = apierror.ErrNotFound
	ErrDependencyUnsupported    = apierror.ErrDependencyUnsupported
)

// ErrorFromProto is apierror's, re-exported for the same reason as the type.
func ErrorFromProto(p *fabricv0.Error) error { return apierror.ErrorFromProto(p) }
