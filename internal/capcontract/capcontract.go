// Package capcontract computes the stable portion of a capability advert.
// Attributes and resource requirements describe an instance; everything else
// is the callable contract and must remain identical across interchangeable
// providers and from submission through placement.
package capcontract

import (
	"github.com/zeebo/blake3"
	"google.golang.org/protobuf/proto"

	fabricv0 "github.com/phenomenon0/fabric/proto/fabric/v0"
)

// Fingerprint returns a BLAKE3-256 digest of the deterministic capability
// encoding after instance-only fields have been removed.
func Fingerprint(c *fabricv0.Capability) []byte {
	if c == nil {
		return nil
	}
	contract := proto.Clone(c).(*fabricv0.Capability)
	contract.Attrs = nil
	contract.Requires = nil
	b, err := proto.MarshalOptions{Deterministic: true}.Marshal(contract)
	if err != nil {
		panic("fabric/capcontract: marshal compiled capability: " + err.Error())
	}
	sum := blake3.Sum256(b)
	return sum[:]
}

// Equal reports whether two adverts are interchangeable for one task. It is
// intentionally stronger than request-schema equality: retryability, timeout,
// cost, risk, side effects, and the reply schema all affect caller safety.
func Equal(a, b *fabricv0.Capability) bool {
	return string(Fingerprint(a)) == string(Fingerprint(b))
}
