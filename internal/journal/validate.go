// Package journal defines the bounded wire-to-ledger metadata contract shared
// by workers and the authoritative store.
package journal

import (
	"errors"
	"fmt"
	"strings"
	"unicode"
	"unicode/utf8"
)

const (
	MaxTypeBytes      = 128
	MaxDedupeKeyBytes = 256
	MaxPayloadBytes   = 256 << 10
)

var (
	ErrInvalidMetadata = errors.New("fabric/journal: invalid event metadata")
	ErrPayloadTooLarge = errors.New("fabric/journal: event payload exceeds configured byte limit")
)

// Validate rejects values that could create an oversized or ambiguous
// append-only row. Both metadata fields remain printable UTF-8 because the
// public journal type is deliberately open to adapter-defined vocabularies.
func Validate(typ, payload, dedupeKey string) error {
	if len(payload) > MaxPayloadBytes {
		return fmt.Errorf("payload is %d bytes (max %d): %w", len(payload), MaxPayloadBytes, ErrPayloadTooLarge)
	}
	if typ == "" || len(typ) > MaxTypeBytes || !utf8.ValidString(typ) || strings.TrimSpace(typ) != typ {
		return fmt.Errorf("event type length, encoding, or edge whitespace: %w", ErrInvalidMetadata)
	}
	for _, r := range typ {
		if unicode.IsControl(r) {
			return fmt.Errorf("event type contains a control character: %w", ErrInvalidMetadata)
		}
	}
	if dedupeKey == "" {
		return nil
	}
	if len(dedupeKey) > MaxDedupeKeyBytes || !utf8.ValidString(dedupeKey) || strings.TrimSpace(dedupeKey) != dedupeKey {
		return fmt.Errorf("dedupe key length, encoding, or edge whitespace: %w", ErrInvalidMetadata)
	}
	for _, r := range dedupeKey {
		if unicode.IsControl(r) {
			return fmt.Errorf("dedupe key contains a control character: %w", ErrInvalidMetadata)
		}
	}
	return nil
}
