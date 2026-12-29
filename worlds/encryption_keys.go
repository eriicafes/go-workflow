package worlds

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"regexp"
	"slices"
	"strings"
	"time"
)

// EncryptionKeyFunc resolves a run's 32-byte encryption key, or nil to store
// the run unencrypted. deploymentID is the run's deployment when the caller
// knows it.
type EncryptionKeyFunc func(ctx context.Context, runID RunID, deploymentID string) ([]byte, error)

// EncryptionKeyEntry is one root key of a World's encryption key list and
// the run creation time from which it applies.
type EncryptionKeyEntry struct {
	// ID names the entry in error messages. It is unique within the list.
	ID string
	// From is the first run creation time the entry applies to.
	From time.Time
	// Key is a 32-byte root key, or nil to store the runs created from From
	// until the next entry unencrypted.
	Key []byte
}

// UnmarshalJSON reads an entry of a World's key list variable:
// {"id", "from", "key"}, with from an ISO 8601 time with Z or a UTC offset,
// a bare YYYY-MM-DD date read as UTC, or epoch milliseconds, and key a base64
// string or null.
func (e *EncryptionKeyEntry) UnmarshalJSON(data []byte) error {
	var raw struct {
		ID   any             `json:"id"`
		From json.RawMessage `json:"from"`
		Key  json.RawMessage `json:"key"`
	}
	if err := json.Unmarshal(data, &raw); err != nil {
		return keyListError("every entry must be an object")
	}
	id, _ := raw.ID.(string)
	if id == "" {
		return keyListError("every entry needs a non-empty string id")
	}
	from, err := parseKeyFrom(id, raw.From)
	if err != nil {
		return err
	}
	key, err := parseRootKey(id, raw.Key)
	if err != nil {
		return err
	}
	*e = EncryptionKeyEntry{ID: id, From: from, Key: key}
	return nil
}

// EncryptionKeyList is the dated root key list scheme of a World, as the
// SDK's Postgres World keys runs.
type EncryptionKeyList struct {
	// World names the World in errors, such as Postgres.
	World string
	// Env is the environment variable the list is read from when the World
	// is configured with neither keys nor a key function.
	Env string
	// Label is the scope each run's key is derived in, as <Label>|<runID>.
	// It is part of every stored ciphertext's key, so changing it leaves
	// encrypted runs unreadable.
	Label string
}

// KeyFunc returns a World's key function: keyFunc, a resolver of entries,
// or else of the list in l.Env, or nil when none is set. keyFunc can't be
// combined with a key list.
func (l EncryptionKeyList) KeyFunc(entries []EncryptionKeyEntry, keyFunc EncryptionKeyFunc) (EncryptionKeyFunc, error) {
	if entries == nil {
		parsed, err := l.Parse(os.Getenv(l.Env))
		if err != nil {
			return nil, err
		}
		entries = parsed
	}
	if keyFunc != nil {
		if entries != nil {
			return nil, fmt.Errorf("workflow: pass either EncryptionKeyForRun or encryption keys (EncryptionKeys or %s) to the %s World, not both", l.Env, l.World)
		}
		return keyFunc, nil
	}
	if entries == nil {
		return nil, nil
	}
	return l.Resolver(entries)
}

// Resolver returns the key function of a root key list. Each run uses the
// newest entry whose From is at or before the run's creation time, read from
// the ULID in its ID, so every process maps a run to the same entry without
// I/O. The run's key is HKDF-SHA256 of that entry's root key, with 32 zero
// bytes as salt and <Label>|<runID> as info. Runs created before the oldest
// entry, or under a nil entry, are stored unencrypted. A malformed list, or
// one with a duplicate ID or From, is an error.
func (l EncryptionKeyList) Resolver(entries []EncryptionKeyEntry) (EncryptionKeyFunc, error) {
	ids := map[string]bool{}
	froms := map[int64]bool{}
	resolved := make([]EncryptionKeyEntry, 0, len(entries))
	for _, entry := range entries {
		if entry.ID == "" {
			return nil, l.invalid(keyListError("every entry needs a non-empty string id"))
		}
		if ids[entry.ID] {
			return nil, l.invalid(keyListError(fmt.Sprintf("duplicate id %q", entry.ID)))
		}
		ids[entry.ID] = true
		from := entry.From.UnixMilli()
		if froms[from] {
			return nil, l.invalid(keyListError(fmt.Sprintf("entry %q: another entry has the same from", entry.ID)))
		}
		froms[from] = true
		if entry.Key != nil && len(entry.Key) != rootKeySize {
			return nil, l.invalid(keyListError(fmt.Sprintf("entry %q: key must be %d bytes, or nil", entry.ID, rootKeySize)))
		}
		resolved = append(resolved, EncryptionKeyEntry{ID: entry.ID, From: entry.From, Key: bytes.Clone(entry.Key)})
	}
	slices.SortFunc(resolved, func(a, b EncryptionKeyEntry) int { return b.From.Compare(a.From) })
	label := l.Label
	return func(_ context.Context, runID RunID, _ string) ([]byte, error) {
		// An ID without a ULID time can't have been encrypted by this
		// resolver either, so it reads as unencrypted.
		createdAt, ok := runIDTime(runID)
		if !ok {
			return nil, nil
		}
		index := slices.IndexFunc(resolved, func(entry EncryptionKeyEntry) bool { return !entry.From.After(createdAt) })
		if index < 0 || resolved[index].Key == nil {
			return nil, nil
		}
		return DeriveRunKey(resolved[index].Key, label, runID)
	}, nil
}

// Parse parses a JSON key list as l.Env holds it, or returns nil when value
// is empty.
func (l EncryptionKeyList) Parse(value string) ([]EncryptionKeyEntry, error) {
	if strings.TrimSpace(value) == "" {
		return nil, nil
	}
	var raw any
	if err := json.Unmarshal([]byte(value), &raw); err != nil {
		return nil, l.invalid(keyListError(l.Env + " is not valid JSON"))
	}
	if _, ok := raw.([]any); !ok {
		return nil, l.invalid(keyListError(l.Env + " must be a JSON array of { id, from, key } entries"))
	}
	entries := []EncryptionKeyEntry{}
	if err := json.Unmarshal([]byte(value), &entries); err != nil {
		return nil, l.invalid(err)
	}
	return entries, nil
}

// invalid names the World in the error of a malformed key list.
func (l EncryptionKeyList) invalid(err error) error {
	var list keyListError
	if errors.As(err, &list) {
		return fmt.Errorf("workflow: invalid %s World encryption keys: %s", l.World, string(list))
	}
	return fmt.Errorf("workflow: invalid %s World encryption keys: %w", l.World, err)
}

// keyListError is the error of a malformed key list.
type keyListError string

func (e keyListError) Error() string { return "workflow: invalid encryption keys: " + string(e) }

// rootKeySize is the size of a root key.
const rootKeySize = 32

// absoluteTime matches the ISO 8601 times that mean the same instant in every
// process: a date-time with Z or an offset, or a bare date. A date-time
// without either would be read in each host's local timezone.
var absoluteTime = regexp.MustCompile(`(?i)^\d{4}-\d{2}-\d{2}(?:T\d{2}:\d{2}(?::\d{2}(?:\.\d+)?)?(?:Z|[+-]\d{2}:\d{2}))?$`)

// base64Key matches a standard base64 string.
var base64Key = regexp.MustCompile(`^[A-Za-z0-9+/]+={0,2}$`)

// parseKeyFrom reads an entry's from: an absolute ISO 8601 time or epoch
// milliseconds.
func parseKeyFrom(id string, raw json.RawMessage) (time.Time, error) {
	var value any
	if err := json.Unmarshal(raw, &value); err == nil {
		switch value := value.(type) {
		case float64:
			return time.UnixMilli(int64(value)).UTC(), nil
		case string:
			if !absoluteTime.MatchString(value) {
				return time.Time{}, keyListError(fmt.Sprintf("entry %q: from is not an ISO 8601 time with a zone", id))
			}
			for _, layout := range []string{time.DateOnly, "2006-01-02T15:04Z07:00", time.RFC3339Nano} {
				if from, err := time.Parse(layout, strings.ToUpper(value)); err == nil {
					return from.UTC(), nil
				}
			}
		}
	}
	return time.Time{}, keyListError(fmt.Sprintf("entry %q: from is not a valid time", id))
}

// parseRootKey reads an entry's key: a base64 string of 32 bytes, with or
// without padding, or null.
func parseRootKey(id string, raw json.RawMessage) ([]byte, error) {
	var value any
	if len(raw) > 0 {
		if err := json.Unmarshal(raw, &value); err == nil && value == nil {
			return nil, nil
		}
	}
	text, ok := value.(string)
	if ok && !base64Key.MatchString(text) {
		return nil, keyListError(fmt.Sprintf("entry %q: key is not base64", id))
	}
	key, err := base64.RawStdEncoding.DecodeString(strings.TrimRight(text, "="))
	if !ok || err != nil || len(key) != rootKeySize {
		return nil, keyListError(fmt.Sprintf("entry %q: key must be %d bytes, or null", id, rootKeySize))
	}
	return key, nil
}
