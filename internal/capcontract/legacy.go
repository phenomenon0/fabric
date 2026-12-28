package capcontract

// LegacyTask reports the shape written by a fabric coordinator before the
// end-to-end capability contract columns were added.  It is deliberately an
// all-or-nothing test: accepting a partially populated record would turn a
// missing field into a silently guessed contract.
func LegacyTask(requestType string, replyFP []byte, replyType string, contractFP []byte, timeoutMS uint32) bool {
	return requestType == "" && len(replyFP) == 0 && replyType == "" && len(contractFP) == 0 && timeoutMS == 0
}
