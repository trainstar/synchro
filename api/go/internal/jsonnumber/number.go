// Package jsonnumber writes JSON number text in the RFC 8785 spelling of its
// finite IEEE 754 binary64 value.
package jsonnumber

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"sort"
	"strconv"
	"strings"
	"unicode/utf16"
	"unicode/utf8"
)

var errMalformedDocument = errors.New("JSON document is malformed")

// Canonical parses JSON number text as a finite binary64 value. It returns
// that value and its RFC 8785 number text. Negative zero becomes 0.
func Canonical(text string) (float64, string, error) {
	parsed, err := strconv.ParseFloat(text, 64)
	if err != nil || math.IsInf(parsed, 0) || math.IsNaN(parsed) {
		return 0, "", errors.New("JSON number is outside finite binary64")
	}
	if parsed == 0 {
		return 0, "0", nil
	}
	encoded, err := json.Marshal(parsed)
	if err != nil {
		return 0, "", fmt.Errorf("canonicalizing JSON number: %w", err)
	}
	return parsed, string(encoded), nil
}

// CanonicalizeTokens replaces each number token whose text differs from
// Canonical. All other bytes stay unchanged, and the input slice is returned
// when no token changes. The input must be exactly one complete UTF-8 JSON
// value. Error text never contains document content.
func CanonicalizeTokens(document []byte) ([]byte, error) {
	return canonicalizeTokens(document, nil, nil)
}

// CanonicalizeTokensAndCheckMember also flags possible top-level object members
// during the number scan. The caller resolves escaped keys and duplicate names
// with encoding/json only when the flag is set.
func CanonicalizeTokensAndCheckMember(document []byte, name string) ([]byte, bool, error) {
	var possible bool
	result, err := canonicalizeTokens(document, []byte(name), &possible)
	return result, possible, err
}

func canonicalizeTokens(document, name []byte, possible *bool) ([]byte, error) {
	// json.Valid owns the grammar and rejects trailing input. In valid JSON,
	// only a number starts with '-' or a digit outside a string.
	if !utf8.Valid(document) || !json.Valid(document) {
		return nil, errMalformedDocument
	}
	var output []byte
	copied, depth := 0, 0
	for index := 0; index < len(document); {
		switch character := document[index]; {
		case character == '{' || character == '[':
			depth++
			index++
		case character == '}' || character == ']':
			depth--
			index++
		case character == '"':
			start := index + 1
			for index++; document[index] != '"'; index++ {
				if document[index] == '\\' {
					index++
				}
			}
			if possible != nil && depth == 1 && !*possible {
				token := document[start:index]
				if bytes.EqualFold(token, name) || bytes.IndexByte(token, '\\') >= 0 {
					rest := bytes.TrimLeft(document[index+1:], " \r\n\t")
					*possible = len(rest) > 0 && rest[0] == ':'
				}
			}
			index++
		case character == '-' || '0' <= character && character <= '9':
			start := index
			for index < len(document) && strings.IndexByte("+-.0123456789Ee", document[index]) >= 0 {
				index++
			}
			token := string(document[start:index])
			_, canonical, err := Canonical(token)
			if err != nil {
				// An out-of-range number can precede a protocol error member.
				if possible != nil {
					*possible = true
				}
				return nil, err
			}
			if canonical == token {
				continue
			}
			if output == nil {
				output = make([]byte, 0, len(document))
			}
			output = append(output, document[copied:start]...)
			output = append(output, canonical...)
			copied = index
		default:
			index++
		}
	}
	if output == nil {
		return document, nil
	}
	return append(output, document[copied:]...), nil
}

// CanonicalizeObject normalizes a PostgreSQL JSONB object to RFC 8785.
// PostgreSQL already guarantees unique names. Binary64 row fields may
// legitimately exceed the safe integer range of portable seed manifests.
func CanonicalizeObject(raw []byte) ([]byte, error) {
	if !utf8.Valid(raw) || !json.Valid(raw) {
		return nil, errMalformedDocument
	}
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.UseNumber()
	var value map[string]any
	if err := decoder.Decode(&value); err != nil || value == nil {
		return nil, errMalformedDocument
	}
	return EncodeCanonical(value, func(number string) (string, error) {
		_, text, err := Canonical(number)
		return text, err
	})
}

// EncodeCanonical shares RFC 8785 ordering and escaping with portable seeds,
// whose numeric domain has additional integer constraints.
func EncodeCanonical(value any, encodeNumber func(string) (string, error)) ([]byte, error) {
	var output []byte
	if err := appendCanonicalJSON(&output, value, encodeNumber); err != nil {
		return nil, err
	}
	return output, nil
}

func appendCanonicalJSON(output *[]byte, value any, encodeNumber func(string) (string, error)) error {
	switch value := value.(type) {
	case nil:
		*output = append(*output, "null"...)
	case bool:
		if value {
			*output = append(*output, "true"...)
		} else {
			*output = append(*output, "false"...)
		}
	case string:
		if !utf8.ValidString(value) {
			return errors.New("JSON string contains invalid UTF-8")
		}
		appendCanonicalJSONString(output, value)
	case json.Number:
		encoded, err := encodeNumber(value.String())
		if err != nil {
			return err
		}
		*output = append(*output, encoded...)
	case int:
		*output = strconv.AppendInt(*output, int64(value), 10)
	case int32:
		*output = strconv.AppendInt(*output, int64(value), 10)
	case int64:
		*output = strconv.AppendInt(*output, value, 10)
	case uint:
		*output = strconv.AppendUint(*output, uint64(value), 10)
	case uint32:
		*output = strconv.AppendUint(*output, uint64(value), 10)
	case uint64:
		*output = strconv.AppendUint(*output, value, 10)
	case float64:
		encoded, err := encodeNumber(strconv.FormatFloat(value, 'g', -1, 64))
		if err != nil {
			return err
		}
		*output = append(*output, encoded...)
	case []any:
		*output = append(*output, '[')
		for index, element := range value {
			if index > 0 {
				*output = append(*output, ',')
			}
			if err := appendCanonicalJSON(output, element, encodeNumber); err != nil {
				return err
			}
		}
		*output = append(*output, ']')
	case map[string]any:
		keys := make([]string, 0, len(value))
		for key := range value {
			if !utf8.ValidString(key) {
				return errors.New("JSON object member name contains invalid UTF-8")
			}
			keys = append(keys, key)
		}
		sortJSONKeys(keys)
		*output = append(*output, '{')
		for index, key := range keys {
			if index > 0 {
				*output = append(*output, ',')
			}
			appendCanonicalJSONString(output, key)
			*output = append(*output, ':')
			if err := appendCanonicalJSON(output, value[key], encodeNumber); err != nil {
				return err
			}
		}
		*output = append(*output, '}')
	default:
		return fmt.Errorf("JSON value has unsupported type %T", value)
	}
	return nil
}

func appendCanonicalJSONString(output *[]byte, value string) {
	*output = append(*output, '"')
	for _, character := range value {
		switch character {
		case '"':
			*output = append(*output, '\\', '"')
		case '\\':
			*output = append(*output, '\\', '\\')
		case '\b':
			*output = append(*output, '\\', 'b')
		case '\f':
			*output = append(*output, '\\', 'f')
		case '\n':
			*output = append(*output, '\\', 'n')
		case '\r':
			*output = append(*output, '\\', 'r')
		case '\t':
			*output = append(*output, '\\', 't')
		default:
			if character < 0x20 {
				*output = append(*output, '\\', 'u', '0', '0', "0123456789abcdef"[character>>4], "0123456789abcdef"[character&0x0f])
				continue
			}
			*output = append(*output, string(character)...)
		}
	}
	*output = append(*output, '"')
}

func sortJSONKeys(keys []string) {
	sort.Slice(keys, func(i, j int) bool { return compareUTF16(keys[i], keys[j]) < 0 })
}

func compareUTF16(left, right string) int {
	leftUnits := utf16.Encode([]rune(left))
	rightUnits := utf16.Encode([]rune(right))
	for index := 0; index < len(leftUnits) && index < len(rightUnits); index++ {
		if leftUnits[index] < rightUnits[index] {
			return -1
		}
		if leftUnits[index] > rightUnits[index] {
			return 1
		}
	}
	if len(leftUnits) < len(rightUnits) {
		return -1
	}
	if len(leftUnits) > len(rightUnits) {
		return 1
	}
	return 0
}
