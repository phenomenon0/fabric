package sched

import (
	"bytes"

	"github.com/phenomenon0/fabric/internal/capcontract"
	fabricv0 "github.com/phenomenon0/fabric/proto/fabric/v0"
	"github.com/phenomenon0/fabric/store"
)

// taskCapabilityMatches is the rolling-upgrade fence for a task row.  A row
// from before the contract columns existed has no way to name reply type,
// timeout, retryability, or safety policy. It may meet only an equally legacy
// advert; migration retires it when a current worker is present rather than
// filling fields in from a mutable live provider. Once any new field is
// present, all current fields are compared strictly.
func taskCapabilityMatches(t *store.Task, c *fabricv0.Capability) bool {
	if t == nil || c == nil || !bytes.Equal(c.GetRequestFp(), t.RequestFP) {
		return false
	}
	if capcontract.LegacyTask(t.RequestType, t.ReplyFP, t.ReplyType, t.ContractFP, t.CapabilityTimeoutMS) {
		return c.GetRequestType() == "" && len(c.GetReplyFp()) == 0 &&
			c.GetReplyType() == "" && c.GetTimeoutMs() == 0
	}
	return t.RequestType == c.GetRequestType() &&
		bytes.Equal(t.ReplyFP, c.GetReplyFp()) &&
		t.ReplyType == c.GetReplyType() &&
		t.CapabilityTimeoutMS == c.GetTimeoutMs() &&
		len(t.ContractFP) > 0 && bytes.Equal(t.ContractFP, capcontract.Fingerprint(c))
}

// taskContractFieldsValid prevents a partially migrated row from being
// admitted as an unplaced task forever.  A legacy row is valid by definition;
// a current row must carry the immutable contract fingerprint.  The remaining
// fields are checked against a live advert by taskCapabilityMatches.
func taskContractFieldsValid(t *store.Task) bool {
	return t != nil && (capcontract.LegacyTask(t.RequestType, t.ReplyFP, t.ReplyType, t.ContractFP, t.CapabilityTimeoutMS) || len(t.ContractFP) > 0)
}
