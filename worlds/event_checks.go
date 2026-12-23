package worlds

import (
	"bytes"
	"encoding/json"
	"fmt"
	"maps"
	"slices"
	"strings"
	"time"
	"unicode/utf16"
)

// Run attribute limits.
const (
	// MaxAttributeKeyLength is the longest attribute key, in UTF-16 code
	// units as JavaScript counts a string's length.
	MaxAttributeKeyLength = 256
	// MaxAttributeValueBytes is the longest attribute value in UTF-8 bytes.
	MaxAttributeValueBytes = 256
	// MaxAttributesPerRun is the most attributes one run holds.
	MaxAttributesPerRun = 64
	// ReservedAttributePrefix starts the keys reserved for framework and
	// library code, such as RetentionAttribute.
	ReservedAttributePrefix = "$"
)

// CheckAttributes returns an error matching ErrAttributeInvalid unless
// attributes are within the limits: at most MaxAttributesPerRun, with
// non-empty keys of at most MaxAttributeKeyLength and values of at most
// MaxAttributeValueBytes. Keys starting with ReservedAttributePrefix are
// refused unless allowReserved. Errors carry the SDK's messages, checked in
// key order.
func CheckAttributes(attributes map[string]string, allowReserved bool) error {
	keys := slices.Sorted(maps.Keys(attributes))
	changes := make([]AttributeChange, len(keys))
	for index, key := range keys {
		value := attributes[key]
		changes[index] = AttributeChange{Key: key, Value: &value}
	}
	return CheckAttributeChanges(nil, changes, allowReserved)
}

// Run ID time limits of a run's creation, which the World rules check.
const (
	// RunIDMaxAge is how far in the past a new run's ID may have been minted.
	RunIDMaxAge = 24 * time.Hour
	// RunIDMaxLead is how far in the future a new run's ID may be minted.
	RunIDMaxLead = 5 * time.Minute
)

// CheckAttributeChanges returns an error matching ErrAttributeInvalid
// unless an attr_set's changes may apply to a run's attributes: each key and
// value within the limits of CheckAttributes, each key changed once, and at
// most MaxAttributesPerRun attributes after the changes.
func CheckAttributeChanges(attributes map[string]string, changes []AttributeChange, allowReserved bool) error {
	for _, change := range changes {
		if err := checkAttributeKey(change.Key, allowReserved); err != nil {
			return err
		}
		if change.Value != nil && len(*change.Value) > MaxAttributeValueBytes {
			return attributeError(fmt.Sprintf("Attribute value byte length %d exceeds limit %d", len(*change.Value), MaxAttributeValueBytes))
		}
	}
	seen := make(map[string]bool, len(changes))
	count := len(attributes)
	for _, change := range changes {
		if seen[change.Key] {
			return attributeError(fmt.Sprintf("Attribute key %s appears more than once in the same batch", jsonString(change.Key)))
		}
		seen[change.Key] = true
		_, exists := attributes[change.Key]
		switch {
		case change.Value == nil && exists:
			count--
		case change.Value != nil && !exists:
			count++
		}
	}
	if count > MaxAttributesPerRun {
		return attributeError(fmt.Sprintf("Run attribute count would exceed limit %d (post-merge %d)", MaxAttributesPerRun, count))
	}
	return nil
}

// MaxAttrSetDataBytes is the most JSON bytes an attr_set's Data may take.
const MaxAttrSetDataBytes = 8192

// AttrSetDataSize returns the size MaxAttrSetDataBytes limits: the bytes of
// an attr_set's Data as JSON that writes <, > and & as themselves, however
// data escapes them.
func AttrSetDataSize(data []byte) int {
	var value any
	decoder := json.NewDecoder(bytes.NewReader(data))
	decoder.UseNumber()
	if decoder.Decode(&value) != nil {
		return len(data)
	}
	var plain bytes.Buffer
	encoder := json.NewEncoder(&plain)
	encoder.SetEscapeHTML(false)
	if encoder.Encode(value) != nil {
		return len(data)
	}
	return plain.Len() - 1 // Encode ends with a newline.
}

// CheckAttrSet returns ErrAttributeInvalid unless the attr_set Data is within
// MaxAttrSetDataBytes and may apply to a run's attributes.
func CheckAttrSet(attributes map[string]string, data []byte) error {
	if size := AttrSetDataSize(data); size > MaxAttrSetDataBytes {
		return attributeError(fmt.Sprintf("Attribute eventData exceeds limit %d UTF-8 JSON bytes (received %d bytes). Split the changes into smaller setAttributes() calls.", MaxAttrSetDataBytes, size))
	}
	var set DataAttrSet
	if err := json.Unmarshal(data, &set); err != nil {
		return fmt.Errorf("%w: attr_set data: %v", ErrEventInvalid, err)
	}
	return CheckAttributeChanges(attributes, set.Changes, set.AllowReservedAttributes)
}

// attributeError is a run attribute outside the limits, with the SDK's
// message. It matches ErrAttributeInvalid.
type attributeError string

func (e attributeError) Error() string { return string(e) }

func (e attributeError) Is(target error) bool { return target == ErrAttributeInvalid }

// checkAttributeKey returns an attributeError unless key is a valid
// attribute key.
func checkAttributeKey(key string, allowReserved bool) error {
	units := utf16.Encode([]rune(key))
	switch {
	case key == "":
		return attributeError("Attribute key must not be empty")
	case len(units) > MaxAttributeKeyLength:
		prefix := string(utf16.Decode(units[:32]))
		return attributeError(fmt.Sprintf("Attribute key length %d exceeds limit %d: %s\u2026", len(units), MaxAttributeKeyLength, jsonString(prefix)))
	case !allowReserved && strings.HasPrefix(key, ReservedAttributePrefix):
		return attributeError(fmt.Sprintf("Attribute key %s starts with reserved prefix %q \u2014 that namespace is reserved for framework/library code. Set { allowReservedAttributes: true } only if your caller is framework-level.", jsonString(key), ReservedAttributePrefix))
	}
	return nil
}

// jsonString returns s as a JSON string that writes <, > and & as
// themselves, as JavaScript's JSON.stringify does.
func jsonString(s string) string {
	var buffer bytes.Buffer
	encoder := json.NewEncoder(&buffer)
	encoder.SetEscapeHTML(false)
	_ = encoder.Encode(s)
	return strings.TrimSuffix(buffer.String(), "\n")
}
