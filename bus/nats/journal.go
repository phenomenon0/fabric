package nats

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"io"
	"sync"

	"github.com/nats-io/nats.go/jetstream"
	"github.com/phenomenon0/fabric/object"
	"github.com/phenomenon0/fabric/transitionlog"
)

// OpenTransitionLog shares the coordinator's authenticated connection without
// exposing that connection to adapters. Workers never receive journal access.
func (b *Bus) OpenTransitionLog(ctx context.Context, cfg transitionlog.Config) (*transitionlog.NATS, error) {
	if b.durableReplicas != 3 {
		return nil, fmt.Errorf("%w: bus storage is not protected", transitionlog.ErrUnsafeConfig)
	}
	if err := b.validateReplicatedStream(ctx, "KV_"+cellsBucket, true); err != nil {
		return nil, err
	}
	if err := b.validateReplicatedStream(ctx, "OBJ_"+objectsBucket, true); err != nil {
		return nil, err
	}
	return transitionlog.OpenNATS(ctx, b.nc, cfg)
}

func (b *Bus) validateReplicatedStream(ctx context.Context, name string, noExpiry bool) error {
	s, err := b.js.Stream(ctx, name)
	if err != nil {
		return err
	}
	i, err := s.Info(ctx)
	if err != nil {
		return err
	}
	if i.Config.Replicas != 3 || i.Config.Storage != jetstream.FileStorage || (noExpiry && i.Config.MaxAge != 0) {
		return fmt.Errorf("%w: %s requires three persistent replicas without expiry", transitionlog.ErrUnsafeConfig, name)
	}
	if noExpiry && (i.Config.Mirror != nil || len(i.Config.Sources) > 0 || i.Config.SubjectTransform != nil || ((i.Config.MaxBytes > 0 || i.Config.MaxMsgs > 0) && i.Config.Discard == jetstream.DiscardOld)) {
		return fmt.Errorf("%w: %s can transform or evict acknowledged data", transitionlog.ErrUnsafeConfig, name)
	}
	if i.Cluster == nil || i.Cluster.Leader == "" || len(i.Cluster.Replicas) != 2 {
		return fmt.Errorf("%w: %s has no three-peer topology", transitionlog.ErrNotReady, name)
	}
	available := 1
	names := map[string]bool{i.Cluster.Leader: true}
	for _, p := range i.Cluster.Replicas {
		if p == nil || p.Name == "" || names[p.Name] {
			return transitionlog.ErrUnsafeConfig
		}
		names[p.Name] = true
		if p.Current && !p.Offline {
			available++
		}
	}
	if available < 2 {
		return transitionlog.ErrNotReady
	}
	return nil
}

// ArtifactVerifier checks the remote object, not a potentially local-only CAS
// cache. Verified immutable addresses are cached for this coordinator lifetime.
func (b *Bus) ArtifactVerifier() func(context.Context, []string) error {
	var mu sync.Mutex
	verified := map[string]bool{}
	return func(ctx context.Context, refs []string) error {
		mu.Lock()
		defer mu.Unlock()
		if err := b.validateReplicatedStream(ctx, "OBJ_"+objectsBucket, true); err != nil {
			return err
		}
		for _, ref := range refs {
			if !object.Valid(ref) {
				return object.ErrMismatch
			}
			if verified[ref] {
				continue
			}
			r, err := b.GetObject(ctx, ref)
			if err != nil {
				return fmt.Errorf("verify durable artifact: %w", err)
			}
			h := sha256.New()
			_, readErr := io.Copy(h, r)
			closeErr := r.Close()
			if readErr != nil {
				return readErr
			}
			if closeErr != nil {
				return closeErr
			}
			if "1220"+hex.EncodeToString(h.Sum(nil)) != ref {
				return object.ErrMismatch
			}
			verified[ref] = true
		}
		return nil
	}
}
