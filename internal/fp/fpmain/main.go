// Command fpmain prints the Envelope schema fingerprint as hex.
// It exists so the §17 phase-0 criterion ("fingerprint of Envelope identical
// across two clean builds") can be checked by a test that builds and runs a
// second, independent binary rather than trusting one process.
package main

import (
	"encoding/hex"
	"fmt"

	"github.com/phenomenon0/fabric/internal/fp"
	fabricv0 "github.com/phenomenon0/fabric/proto/fabric/v0"
)

func main() {
	fmt.Println(hex.EncodeToString(fp.FingerprintOf(&fabricv0.Envelope{})))
}
