package sched

import (
	"testing"

	"google.golang.org/protobuf/proto"

	"github.com/phenomenon0/fabric/internal/capcontract"
	fabricv0 "github.com/phenomenon0/fabric/proto/fabric/v0"
	"github.com/phenomenon0/fabric/store"
)

func TestTaskCapabilityContractRollingCompatibility(t *testing.T) {
	cap := &fabricv0.Capability{
		Name: "test.echo", RequestFp: []byte("request"), ReplyFp: []byte("reply"),
		RequestType: "fabric.v0.Request", ReplyType: "fabric.v0.Reply", TimeoutMs: 750,
		Idempotent: true, Risk: "read_only", SideEffect: "none",
	}
	typed := &store.Task{
		RequestFP: cap.GetRequestFp(), RequestType: cap.GetRequestType(),
		ReplyFP: cap.GetReplyFp(), ReplyType: cap.GetReplyType(),
		ContractFP: capcontract.Fingerprint(cap), CapabilityTimeoutMS: cap.GetTimeoutMs(),
	}
	if !taskCapabilityMatches(typed, cap) {
		t.Fatal("current task with matching complete contract was rejected")
	}

	legacy := &store.Task{RequestFP: cap.GetRequestFp()}
	if !capcontract.LegacyTask(legacy.RequestType, legacy.ReplyFP, legacy.ReplyType, legacy.ContractFP, legacy.CapabilityTimeoutMS) {
		t.Fatal("empty contract fields were not recognized as legacy")
	}
	if taskCapabilityMatches(legacy, cap) {
		t.Fatal("legacy task was accepted by a current typed provider")
	}
	legacyCap := proto.Clone(cap).(*fabricv0.Capability)
	legacyCap.RequestType, legacyCap.ReplyType, legacyCap.ReplyFp, legacyCap.TimeoutMs = "", "", nil, 0
	if !taskCapabilityMatches(legacy, legacyCap) {
		t.Fatal("legacy task with a matching legacy provider was rejected")
	}
	legacy.RequestFP = []byte("old-request")
	if taskCapabilityMatches(legacy, cap) {
		t.Fatal("legacy task with a request fingerprint mismatch was accepted")
	}

	partial := *typed
	partial.ContractFP = nil
	if taskContractFieldsValid(&partial) {
		t.Fatal("partially populated task was admitted as valid")
	}
	partial = *typed
	partial.ReplyType = "fabric.v0.OtherReply"
	if taskCapabilityMatches(&partial, cap) {
		t.Fatal("typed task with reply type mismatch was accepted")
	}
}
