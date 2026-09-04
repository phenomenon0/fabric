package agentd

import (
	"bytes"
	"encoding/json"
	"io"
	"regexp"
	"strings"
	"unicode"
)

// These are the agent runtime's journal rules, duplicated here because its
// internal redactor is intentionally not importable by adapters. Keep this at
// the durable edge: every event entering the fabric ledger and every reply
// derived from it sees the same scrubber.
var ledgerRedactors = []struct {
	re   *regexp.Regexp
	repl string
}{
	{regexp.MustCompile(`sk-[a-zA-Z0-9_-]{16,}`), "[REDACTED]"},
	{regexp.MustCompile(`AKIA[0-9A-Z]{16}`), "[REDACTED]"},
	{regexp.MustCompile(`gh[oprsu]_[a-zA-Z0-9_]{20,}`), "[REDACTED]"},
	{regexp.MustCompile(`github_pat_[a-zA-Z0-9_]{20,}`), "[REDACTED]"},
	{regexp.MustCompile(`xox[baprs]-[a-zA-Z0-9-]{10,}`), "[REDACTED]"},
	{regexp.MustCompile(`AIza[0-9A-Za-z_-]{35}`), "[REDACTED]"},
	{regexp.MustCompile(`npm_[a-zA-Z0-9]{20,}`), "[REDACTED]"},
	{regexp.MustCompile(`eyJ[a-zA-Z0-9_-]{10,}\.eyJ[a-zA-Z0-9_-]{10,}\.[a-zA-Z0-9_-]{10,}`), "[REDACTED]"},
	{regexp.MustCompile(`(?i)\b(bearer[ \t]+)[a-zA-Z0-9._~+/=-]{8,}`), `${1}[REDACTED]`},
	{regexp.MustCompile(`(?i)(api[_-]?key|apikey|password|passwd|secret|token)=([a-zA-Z0-9_/+.-]{8,})`), "$1=[REDACTED]"},
	{regexp.MustCompile(`(?s)-----BEGIN [A-Z0-9 ]*PRIVATE KEY-----.*?-----END [A-Z0-9 ]*PRIVATE KEY-----`), "[REDACTED]"},
}

// redactJournalJSON first walks valid JSON structurally, so escaped strings,
// nested objects, arrays, and non-string values under secret-bearing field
// names are scrubbed. Pattern redaction then catches credentials embedded in
// otherwise ordinary text. Malformed input still receives the pattern pass.
func redactJournalJSON(b []byte) []byte {
	var value any
	dec := json.NewDecoder(bytes.NewReader(b))
	dec.UseNumber()
	if err := dec.Decode(&value); err == nil {
		var trailing any
		if err := dec.Decode(&trailing); err == io.EOF {
			value = redactValue(value)
			if encoded, marshalErr := json.Marshal(value); marshalErr == nil {
				b = encoded
			}
		}
	}
	for _, rule := range ledgerRedactors {
		b = rule.re.ReplaceAll(b, []byte(rule.repl))
	}
	return b
}

func redactValue(value any) any {
	switch v := value.(type) {
	case map[string]any:
		for key, child := range v {
			if sensitiveJournalKey(key) {
				v[key] = "[REDACTED]"
			} else {
				v[key] = redactValue(child)
			}
		}
		return v
	case []any:
		for i := range v {
			v[i] = redactValue(v[i])
		}
		return v
	case string:
		for _, rule := range ledgerRedactors {
			v = rule.re.ReplaceAllString(v, rule.repl)
		}
		return v
	default:
		return value
	}
}

func sensitiveJournalKey(key string) bool {
	var normalized strings.Builder
	for _, r := range strings.ToLower(key) {
		if unicode.IsLetter(r) || unicode.IsDigit(r) {
			normalized.WriteRune(r)
		}
	}
	n := normalized.String()
	switch n {
	case "authorization", "cookie", "setcookie", "token", "secret", "password", "passwd", "credentials":
		return true
	}
	return strings.HasSuffix(n, "apikey") ||
		strings.HasSuffix(n, "token") ||
		strings.HasSuffix(n, "accesstoken") ||
		strings.HasSuffix(n, "refreshtoken") ||
		strings.HasSuffix(n, "clientsecret") ||
		strings.HasSuffix(n, "secretkey") ||
		strings.HasSuffix(n, "privatekey") ||
		strings.Contains(n, "password") ||
		strings.Contains(n, "credential")
}

func redactJournalText(s string) string { return string(redactJournalJSON([]byte(s))) }
