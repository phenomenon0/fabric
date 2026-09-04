// Package protocol holds small wire-level bounds shared by the coordinator
// and worker without coupling either runtime package to the other.
package protocol

// MaxRenewLeases bounds one worker's batched lease-renewal message and thus
// the number of SQL updates one inbound request can force. It is deliberately
// far above normal worker concurrency while remaining cheap to validate.
const MaxRenewLeases = 4096
