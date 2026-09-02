package nats

import natsgo "github.com/nats-io/nats.go"

// TestingConn hands a test the underlying connection so it can reach past the
// Bus interface — deleting a KV key to prove Watch reports it gone, or reading
// a bucket's config. It lives in an _test file because that is the only caller
// there should ever be: production code that needs a NATS primitive needs a
// bus method, not an escape hatch.
func TestingConn(b *Bus) *natsgo.Conn { return b.nc }
