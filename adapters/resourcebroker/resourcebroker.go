// Package resourcebroker exposes one worker-local resourcebroker.Broker over
// the typed host.resource Command capability.
package resourcebroker

import (
	"context"
	"errors"
	"fmt"
	"math"
	"time"

	"github.com/phenomenon0/fabric"
	fabricv0 "github.com/phenomenon0/fabric/proto/fabric/v0"
	broker "github.com/phenomenon0/fabric/resourcebroker"
)

// Cap is the one command capability served by this adapter.
const Cap = "host.resource"

const callTimeout = 30 * time.Second

// Config names the fixed devices of this worker process. Device capacities
// are deliberately configuration, not caller input: a caller may ask to load
// a model of a stated byte size, but cannot enlarge a host's physical card.
type Config struct {
	Devices    map[string]int64
	DefaultTTL time.Duration
}

// New validates Config and constructs the broker that a worker process shares
// with every local adapter. In particular, a model-serving adapter can use the
// returned pointer around its real load/unload calls while host.resource offers
// operators the same ledger over the Command lane.
func New(cfg Config) (*broker.Broker, error) {
	if len(cfg.Devices) == 0 {
		return nil, fmt.Errorf("resourcebroker: at least one device capacity is required")
	}
	for device, capacity := range cfg.Devices {
		if device == "" || capacity < 0 {
			return nil, fmt.Errorf("resourcebroker: device names must be non-empty and capacities non-negative")
		}
	}
	return broker.New(broker.Config{Devices: cfg.Devices, DefaultTTL: cfg.DefaultTTL}), nil
}

// Register publishes host.resource for b. It does not construct a broker: the
// caller owns the pointer so every adapter in this worker can use the exact
// same serialized residency ledger.
func Register(f *fabric.Fabric, b *broker.Broker) error {
	if b == nil {
		return fmt.Errorf("resourcebroker: nil broker")
	}
	node := f.Advert().GetNode()
	return fabric.Provide(f, fabric.Capability{
		Name:       Cap,
		Attrs:      map[string]string{"node": node},
		Idempotent: false, // pin/unpin are reference-counted mutations.
		Risk:       fabric.RiskLowWrite,
		SideEffect: fabric.SideEffectReversible,
		Timeout:    callTimeout,
	}, func(ctx context.Context, in *fabricv0.ResourceRequest) (*fabricv0.ResourceReply, error) {
		return handle(ctx, b, in)
	})
}

// handle serves one host.resource operation. The caller's context bounds the
// operation's wait on the broker gate (AcquireContext/ReconcileResidentSet
// Context): an operator request is never stranded invisibly behind a wedged
// lifecycle holder.
func handle(ctx context.Context, b *broker.Broker, in *fabricv0.ResourceRequest) (*fabricv0.ResourceReply, error) {
	if in == nil {
		return nil, schema("resource request is required")
	}
	switch in.GetOperation() {
	case fabricv0.ResourceOperation_RESOURCE_OPERATION_SNAPSHOT:
		return snapshotReply(b.Snapshot()), nil
	case fabricv0.ResourceOperation_RESOURCE_OPERATION_ACQUIRE:
		if in.GetAcquire() == nil {
			return nil, schema("acquire operation requires acquire")
		}
		a := in.GetAcquire()
		ttl, err := duration(a.GetTtlMs())
		if err != nil {
			return nil, schema(err.Error())
		}
		out, err := b.AcquireContext(ctx, broker.AcquireRequest{ID: a.GetId(), Device: a.GetDevice(), Model: a.GetModel(), Bytes: a.GetBytes(), TTL: ttl})
		if err != nil {
			return nil, brokerError(err)
		}
		return &fabricv0.ResourceReply{Lease: leaseProto(out.Lease), Acquisition: out.Kind.String()}, nil
	case fabricv0.ResourceOperation_RESOURCE_OPERATION_RECONCILE:
		if in.GetReconcile() == nil {
			return nil, schema("reconcile operation requires reconcile")
		}
		r := in.GetReconcile()
		residents := make([]broker.Resident, 0, len(r.GetResidents()))
		for _, resident := range r.GetResidents() {
			residents = append(residents, broker.Resident{Model: resident.GetModel(), Bytes: resident.GetBytes()})
		}
		if err := b.ReconcileResidentSetContext(ctx, r.GetDevice(), residents); err != nil {
			return nil, brokerError(err)
		}
		return snapshotReply(b.Snapshot()), nil
	case fabricv0.ResourceOperation_RESOURCE_OPERATION_PIN:
		if err := b.Pin(in.GetLeaseId()); err != nil {
			return nil, brokerError(err)
		}
		return snapshotReply(b.Snapshot()), nil
	case fabricv0.ResourceOperation_RESOURCE_OPERATION_TOUCH:
		ttl, err := duration(in.GetTtlMs())
		if err != nil {
			return nil, schema(err.Error())
		}
		lease, err := b.Touch(in.GetLeaseId(), ttl)
		if err != nil {
			return nil, brokerError(err)
		}
		return &fabricv0.ResourceReply{Lease: leaseProto(lease)}, nil
	case fabricv0.ResourceOperation_RESOURCE_OPERATION_UNPIN:
		if err := b.Unpin(in.GetLeaseId()); err != nil {
			return nil, brokerError(err)
		}
		return snapshotReply(b.Snapshot()), nil
	case fabricv0.ResourceOperation_RESOURCE_OPERATION_RELEASE:
		b.Release(in.GetLeaseId())
		return snapshotReply(b.Snapshot()), nil
	case fabricv0.ResourceOperation_RESOURCE_OPERATION_REPORT_OOM:
		ids, err := b.ReportOOM(in.GetDevice(), in.GetModel())
		if err != nil {
			return nil, brokerError(err)
		}
		return &fabricv0.ResourceReply{InvalidatedLeaseIds: ids}, nil
	default:
		return nil, schema("resource operation is required and must be known")
	}
}

func duration(ms int64) (time.Duration, error) {
	if ms > math.MaxInt64/int64(time.Millisecond) || ms < math.MinInt64/int64(time.Millisecond) {
		return 0, fmt.Errorf("ttl_ms overflows a Go duration")
	}
	return time.Duration(ms) * time.Millisecond, nil
}

func snapshotReply(s broker.Snapshot) *fabricv0.ResourceReply {
	out := &fabricv0.ResourceReply{
		Devices: make([]*fabricv0.ResourceDeviceSnapshot, 0, len(s.Devices)),
		Leases:  make([]*fabricv0.ResourceLease, 0, len(s.Leases)),
	}
	for _, device := range s.Devices {
		d := &fabricv0.ResourceDeviceSnapshot{Device: device.Device, CapacityBytes: device.Capacity, UsedBytes: device.Used, FreeBytes: device.Free}
		for _, model := range device.Models {
			d.Models = append(d.Models, &fabricv0.ResourceModel{Model: model.Model, Bytes: model.Bytes, Resident: model.Resident, Pending: model.Pending, Leases: uint32(model.Leases)})
		}
		out.Devices = append(out.Devices, d)
	}
	for _, lease := range s.Leases {
		out.Leases = append(out.Leases, leaseProto(lease))
	}
	return out
}

func leaseProto(lease broker.Lease) *fabricv0.ResourceLease {
	out := &fabricv0.ResourceLease{Id: lease.ID, RequestId: lease.RequestID, Device: lease.Device, Model: lease.Model, Bytes: lease.Bytes, Pinned: uint32(lease.Pinned), Valid: lease.Valid}
	if !lease.ExpiresAt.IsZero() {
		out.ExpiresUnixMs = lease.ExpiresAt.UnixMilli()
	}
	return out
}

func schema(message string) error {
	return &fabric.Error{Code: fabric.ErrSchemaMismatch.Code, Message: "host.resource: " + message}
}

func brokerError(err error) error {
	code := fabric.ErrSchemaMismatch.Code
	retryable := false
	switch {
	case errors.Is(err, broker.ErrNoDevice), errors.Is(err, broker.ErrLeaseNotFound):
		code = fabric.ErrNotFound.Code
	case errors.Is(err, broker.ErrNoCapacity):
		code = fabric.ErrAdmissionRejected.Code
	case errors.Is(err, broker.ErrInvalidRequest), errors.Is(err, broker.ErrRequestConflict), errors.Is(err, broker.ErrPinUnderflow):
		code = fabric.ErrSchemaMismatch.Code
	case errors.Is(err, context.DeadlineExceeded), errors.Is(err, context.Canceled):
		// The operation's bound ended while it waited on the broker gate: the
		// host authority is busy, not wrong. Retryable admission rejection is
		// the honest wire classification.
		code = fabric.ErrAdmissionRejected.Code
		retryable = true
	}
	return &fabric.Error{Code: code, Message: err.Error(), Retryable: retryable}
}
