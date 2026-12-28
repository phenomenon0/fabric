package sched

import (
	"errors"
	"path/filepath"
	"testing"
	"time"

	"github.com/phenomenon0/fabric/bus/inproc"
	"github.com/phenomenon0/fabric/internal/capcontract"
	fabricv0 "github.com/phenomenon0/fabric/proto/fabric/v0"
	"github.com/phenomenon0/fabric/store"
	"google.golang.org/protobuf/proto"
)

func TestDelegateCreatesDedupedConstrainedChild(t *testing.T) {
	now := time.Unix(1_700_000_000, 0)
	st, err := store.Open(filepath.Join(t.TempDir(), "fabric.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = st.Close() })
	parentCap := &fabricv0.Capability{
		Name: "agent.run", Delegates: []string{"llm.generate"}, Idempotent: true,
		RequestFp: []byte("parent-request"), ReplyFp: []byte("parent-reply"),
		RequestType: "parent.Request", ReplyType: "parent.Reply",
		Requires: &fabricv0.Resources{Units: map[string]int64{"cpu_milli": 1}},
	}
	childCap := &fabricv0.Capability{
		Name: "llm.generate", Attrs: map[string]string{"model": "qwen3.6"}, Idempotent: true,
		RequestFp: []byte("child-request"), ReplyFp: []byte("child-reply"),
		RequestType: "child.Request", ReplyType: "child.Reply",
		Requires: &fabricv0.Resources{Units: map[string]int64{"cpu_milli": 2}},
		Cost:     &fabricv0.Cost{PerCallMicro: 7},
	}
	workerID := "omen.boot"
	if err := st.UpsertWorker(now, &fabricv0.Advert{
		WorkerId: workerID, Node: "omen", BootId: "boot",
		Total: &fabricv0.Resources{Units: map[string]int64{"cpu_milli": 4}},
		Free:  &fabricv0.Resources{Units: map[string]int64{"cpu_milli": 4}},
		Caps:  []*fabricv0.Capability{parentCap, childCap},
	}); err != nil {
		t.Fatal(err)
	}
	parentID, _, err := st.Submit(now, store.Submission{
		Queue: "batch", Capability: parentCap.GetName(), Request: []byte("parent"),
		Attrs: parentCap.GetAttrs(), Requires: parentCap.GetRequires().GetUnits(),
		RequestFP: parentCap.GetRequestFp(), RequestType: parentCap.GetRequestType(),
		ReplyFP: parentCap.GetReplyFp(), ReplyType: parentCap.GetReplyType(),
		ContractFP: capcontract.Fingerprint(parentCap), Idempotent: true,
	})
	if err != nil {
		t.Fatal(err)
	}
	if moved, err := st.Admit(now, parentID); err != nil || !moved {
		t.Fatalf("admit parent = %v, %v", moved, err)
	}
	epoch, err := st.Lease(now, parentID, workerID, now.Add(time.Minute), map[string]int64{"cpu_milli": 1})
	if err != nil {
		t.Fatal(err)
	}
	parent, err := st.Get(parentID)
	if err != nil {
		t.Fatal(err)
	}
	c := New(Config{Store: st, Bus: inproc.New(), Cell: "home", Now: func() time.Time { return now }})
	msg := &fabricv0.Delegate{TaskId: parentID, Epoch: epoch, WorkerId: workerID, RunToken: parent.RunToken,
		Capability: childCap.GetName(), Request: []byte("child request"), SemanticKey: "turn-7",
		Attrs: map[string]string{"model": "qwen3.6"}}
	var first fabricv0.DelegateReply
	if err := c.delegate(msg, &first); err != nil {
		t.Fatalf("delegate: %v", err)
	}
	if first.GetChildTaskId() == "" || first.GetDone() {
		t.Fatalf("delegate reply = %s, want a pending child id", first.String())
	}
	child, err := st.Get(first.GetChildTaskId())
	if err != nil {
		t.Fatal(err)
	}
	if child.Parent != "home/"+parentID || child.Attrs["model"] != "qwen3.6" || child.EstCostMicro != 7 {
		t.Fatalf("child parent=%q attrs=%v cost=%d", child.Parent, child.Attrs, child.EstCostMicro)
	}
	var again fabricv0.DelegateReply
	if err := c.delegate(msg, &again); err != nil {
		t.Fatalf("repeat delegate: %v", err)
	}
	if again.GetChildTaskId() != first.GetChildTaskId() {
		t.Fatalf("dedupe child = %q, first = %q", again.GetChildTaskId(), first.GetChildTaskId())
	}
	// The child binding is durable: removing the child capability from the live
	// advert must not make a replay of the pending child depend on placement.
	if err := st.UpsertWorker(now, &fabricv0.Advert{
		WorkerId: workerID, Node: "omen", BootId: "boot",
		Total: &fabricv0.Resources{Units: map[string]int64{"cpu_milli": 4}},
		Free:  &fabricv0.Resources{Units: map[string]int64{"cpu_milli": 4}},
		Caps:  []*fabricv0.Capability{parentCap},
	}); err != nil {
		t.Fatal(err)
	}
	var providerGone fabricv0.DelegateReply
	if err := c.delegate(msg, &providerGone); err != nil {
		t.Fatalf("replay with child provider gone: %v", err)
	}
	if providerGone.GetChildTaskId() != first.GetChildTaskId() {
		t.Fatalf("provider-gone child = %q, first = %q", providerGone.GetChildTaskId(), first.GetChildTaskId())
	}
	conflict := proto.Clone(msg).(*fabricv0.Delegate)
	conflict.Request = []byte("different child request")
	if err := c.delegate(conflict, &fabricv0.DelegateReply{}); !errors.Is(err, store.ErrDependencyConflict) {
		t.Fatalf("digest mismatch = %v, want dependency conflict", err)
	}
	badToken := proto.Clone(msg).(*fabricv0.Delegate)
	badToken.RunToken = "not-the-parent-run"
	if err := c.delegate(badToken, &fabricv0.DelegateReply{}); err != errUnauthorized {
		t.Fatalf("bad run token = %v, want unauthorized", err)
	}
	denied := proto.Clone(msg).(*fabricv0.Delegate)
	denied.Capability = "system.reboot"
	if err := c.delegate(denied, &fabricv0.DelegateReply{}); err != errUnauthorized {
		t.Fatalf("undeclared delegate = %v, want unauthorized", err)
	}
}
