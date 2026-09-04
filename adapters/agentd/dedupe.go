package agentd

import (
	"fmt"
	"strings"
	"unicode"
	"unicode/utf8"
)

const maxDedupeKeyBytes = 256

// validateDedupeKey keeps model- and tool-controlled ids from becoming
// unbounded indexed database values. Empty means "no idempotency key"; a key
// that is present must be canonical printable UTF-8 with no edge whitespace.
func validateDedupeKey(key string) error {
	if key == "" {
		return nil
	}
	if len(key) > maxDedupeKeyBytes {
		return fmt.Errorf("agentd: dedupe key is %d bytes (max %d)", len(key), maxDedupeKeyBytes)
	}
	if !utf8.ValidString(key) {
		return fmt.Errorf("agentd: dedupe key is not valid UTF-8")
	}
	if strings.TrimSpace(key) != key {
		return fmt.Errorf("agentd: dedupe key has leading or trailing whitespace")
	}
	for _, r := range key {
		if unicode.IsControl(r) {
			return fmt.Errorf("agentd: dedupe key contains a control character")
		}
	}
	return nil
}
