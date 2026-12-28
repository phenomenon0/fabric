// Package contractdraft contains executable proposals, not a frozen wire API.
// Nothing in this package is connected to gateway dispatch or authorization.
package contractdraft

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"sort"
	"strconv"
	"strings"
	"unicode/utf8"
)

const Profile = "fabric-json-v1"
const MaxBytes = 1 << 20
const MaxDepth = 64
const maxInteger int64 = 9007199254740991

// CanonicalJSON implements the draft strict subset described in README.md.
// It rejects lossy numbers, duplicate names and invalid Unicode rather than
// interpreting two different requests as the same signed command.
func CanonicalJSON(raw []byte) ([]byte, error) {
	if len(raw) > MaxBytes || !utf8.Valid(raw) || !json.Valid(raw) {
		return nil, errors.New("invalid or oversized JSON")
	}
	if err := validSurrogates(raw); err != nil {
		return nil, err
	}
	d := json.NewDecoder(bytes.NewReader(raw))
	d.UseNumber()
	value, err := readValue(d, 0)
	if err != nil {
		return nil, err
	}
	if _, err := d.Token(); err != io.EOF {
		return nil, errors.New("trailing input")
	}
	var b bytes.Buffer
	encode(&b, value)
	return b.Bytes(), nil
}

// Digest domain-separates this draft profile from existing gateway encodings.
func Digest(raw []byte) (string, error) {
	b, err := CanonicalJSON(raw)
	if err != nil {
		return "", err
	}
	h := sha256.New()
	h.Write([]byte(Profile + "\n"))
	h.Write(b)
	return "sha256:" + hex.EncodeToString(h.Sum(nil)), nil
}

func readValue(d *json.Decoder, depth int) (any, error) {
	if depth > MaxDepth {
		return nil, errors.New("JSON too deep")
	}
	t, err := d.Token()
	if err != nil {
		return nil, err
	}
	switch x := t.(type) {
	case json.Delim:
		switch x {
		case '{':
			m := map[string]any{}
			for d.More() {
				key, err := d.Token()
				if err != nil {
					return nil, err
				}
				k, ok := key.(string)
				if !ok {
					return nil, errors.New("non-string object key")
				}
				if _, found := m[k]; found {
					return nil, errors.New("duplicate object key")
				}
				v, err := readValue(d, depth+1)
				if err != nil {
					return nil, err
				}
				m[k] = v
			}
			_, err = d.Token()
			return m, err
		case '[':
			a := []any{}
			for d.More() {
				v, err := readValue(d, depth+1)
				if err != nil {
					return nil, err
				}
				a = append(a, v)
			}
			_, err = d.Token()
			return a, err
		}
	case json.Number:
		s := string(x)
		if s == "-0" || strings.ContainsAny(s, ".eE") {
			return nil, errors.New("noncanonical integer")
		}
		n, err := strconv.ParseInt(s, 10, 64)
		if err != nil || n < -maxInteger || n > maxInteger {
			return nil, errors.New("integer outside safe range")
		}
		return n, nil
	case nil, bool, string:
		return x, nil
	}
	return nil, errors.New("unsupported JSON value")
}

// encoding/json replaces unpaired surrogate escapes with U+FFFD; reject them
// before decoding. json.Valid already checked the surrounding JSON syntax.
func validSurrogates(raw []byte) error {
	quoted := false
	for i := 0; i < len(raw); i++ {
		if raw[i] == '"' {
			quoted = !quoted
			continue
		}
		if !quoted || raw[i] != '\\' {
			continue
		}
		i++
		if raw[i] != 'u' {
			continue
		}
		v, _ := strconv.ParseUint(string(raw[i+1:i+5]), 16, 16)
		i += 4
		if v >= 0xdc00 && v <= 0xdfff {
			return errors.New("unpaired low surrogate")
		}
		if v < 0xd800 || v > 0xdbff {
			continue
		}
		if i+6 >= len(raw) || raw[i+1] != '\\' || raw[i+2] != 'u' {
			return errors.New("unpaired high surrogate")
		}
		low, err := strconv.ParseUint(string(raw[i+3:i+7]), 16, 16)
		if err != nil || low < 0xdc00 || low > 0xdfff {
			return errors.New("invalid surrogate pair")
		}
		i += 6
	}
	return nil
}

func encode(b *bytes.Buffer, value any) {
	switch v := value.(type) {
	case nil:
		b.WriteString("null")
	case bool:
		b.WriteString(strconv.FormatBool(v))
	case int64:
		b.WriteString(strconv.FormatInt(v, 10))
	case string:
		quote(b, v)
	case []any:
		b.WriteByte('[')
		for i, item := range v {
			if i > 0 {
				b.WriteByte(',')
			}
			encode(b, item)
		}
		b.WriteByte(']')
	case map[string]any:
		keys := make([]string, 0, len(v))
		for k := range v {
			keys = append(keys, k)
		}
		sort.Strings(keys)
		b.WriteByte('{')
		for i, k := range keys {
			if i > 0 {
				b.WriteByte(',')
			}
			quote(b, k)
			b.WriteByte(':')
			encode(b, v[k])
		}
		b.WriteByte('}')
	}
}

func quote(b *bytes.Buffer, s string) {
	b.WriteByte('"')
	for _, r := range s {
		switch r {
		case '"':
			b.WriteString(`\"`)
		case '\\':
			b.WriteString(`\\`)
		case '\b':
			b.WriteString(`\b`)
		case '\f':
			b.WriteString(`\f`)
		case '\n':
			b.WriteString(`\n`)
		case '\r':
			b.WriteString(`\r`)
		case '\t':
			b.WriteString(`\t`)
		default:
			if r < 0x20 {
				fmt.Fprintf(b, `\u%04x`, r)
			} else {
				b.WriteRune(r)
			}
		}
	}
	b.WriteByte('"')
}
