package postgresworld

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

	"github.com/eriicafes/go-workflow/worlds"
)

// EncryptionKeyEntry is one root key of Config.EncryptionKeys and the run
// creation time from which it applies.
type EncryptionKeyEntry struct {
	// ID names the entry in error messages. It is unique within the list.
	ID string
	// From is the first run creation time the entry applies to.
	From time.Time
	// Key is a 32-byte root key, or nil to store the runs created from From
	// until the next entry unencrypted.
	Key []byte
}

// UnmarshalJSON reads an entry of WORKFLOW_POSTGRES_ENCRYPTION_KEYS:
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
		return invalidKeys("every entry must be an object")
	}
	id, _ := raw.ID.(string)
	if id == "" {
		return invalidKeys("every entry needs a non-empty string id")
	}
	from, err := parseFrom(id, raw.From)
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

// EncryptionKeyFunc resolves a run's 32-byte encryption key, or nil to store
// the run unencrypted. deploymentID is the run's deployment when the caller
// knows it.
type EncryptionKeyFunc func(ctx context.Context, runID worlds.RunID, deploymentID string) ([]byte, error)

// rootKeySize is the size of a root key.
const rootKeySize = 32

// runKeyScope is the scope a run's key is derived from its root key in. It
// is part of every stored ciphertext's key, so changing it leaves encrypted
// runs unreadable.
const runKeyScope = "workflow-postgres"

// absoluteTime matches the ISO 8601 times that mean the same instant in every
// process: a date-time with Z or an offset, or a bare date. A date-time
// without either would be read in each host's local timezone.
var absoluteTime = regexp.MustCompile(`(?i)^\d{4}-\d{2}-\d{2}(?:T\d{2}:\d{2}(?::\d{2}(?:\.\d+)?)?(?:Z|[+-]\d{2}:\d{2}))?$`)

// base64Key matches a standard base64 string.
var base64Key = regexp.MustCompile(`^[A-Za-z0-9+/]+={0,2}$`)

// encryptionKeyFunc returns the World's key function: config's
// EncryptionKeyFunc, a resolver of Config.EncryptionKeys, or else of the
// list in WORKFLOW_POSTGRES_ENCRYPTION_KEYS, or nil when none is set.
func encryptionKeyFunc(config Config) (EncryptionKeyFunc, error) {
	entries := config.EncryptionKeys
	if entries == nil {
		parsed, err := parseEncryptionKeysEnv(os.Getenv("WORKFLOW_POSTGRES_ENCRYPTION_KEYS"))
		if err != nil {
			return nil, err
		}
		entries = parsed
	}
	if config.EncryptionKeyFunc != nil {
		if entries != nil {
			return nil, errors.New("workflow/postgres: pass either EncryptionKeyFunc or encryption keys (EncryptionKeys or WORKFLOW_POSTGRES_ENCRYPTION_KEYS), not both")
		}
		return config.EncryptionKeyFunc, nil
	}
	if entries == nil {
		return nil, nil
	}
	return newKeyListResolver(entries)
}

// newKeyListResolver returns the key function of a root key list. Each run
// uses the newest entry whose From is at or before the run's creation time,
// read from the ULID in its ID, so every process maps a run to the same entry
// without I/O. The run's key is HKDF-SHA256 of that entry's root key, with 32
// zero bytes as salt and workflow-postgres|<runID> as info. Runs created
// before the oldest entry, or under a nil entry, are stored unencrypted. A
// malformed list, or one with a duplicate ID or From, is an error.
func newKeyListResolver(entries []EncryptionKeyEntry) (EncryptionKeyFunc, error) {
	ids := map[string]bool{}
	froms := map[int64]bool{}
	resolved := make([]EncryptionKeyEntry, 0, len(entries))
	for _, entry := range entries {
		if entry.ID == "" {
			return nil, invalidKeys("every entry needs a non-empty string id")
		}
		if ids[entry.ID] {
			return nil, invalidKeys(fmt.Sprintf("duplicate id %q", entry.ID))
		}
		ids[entry.ID] = true
		from := entry.From.UnixMilli()
		if froms[from] {
			return nil, invalidKeys(fmt.Sprintf("entry %q: another entry has the same from", entry.ID))
		}
		froms[from] = true
		if entry.Key != nil && len(entry.Key) != rootKeySize {
			return nil, invalidKeys(fmt.Sprintf("entry %q: key must be %d bytes, or nil", entry.ID, rootKeySize))
		}
		resolved = append(resolved, EncryptionKeyEntry{ID: entry.ID, From: entry.From, Key: bytes.Clone(entry.Key)})
	}
	slices.SortFunc(resolved, func(a, b EncryptionKeyEntry) int { return b.From.Compare(a.From) })
	return func(_ context.Context, runID worlds.RunID, _ string) ([]byte, error) {
		// An ID without a ULID time can't have been encrypted by this
		// resolver either, so it reads as unencrypted.
		createdAt, ok := worlds.RunIDTime(runID)
		if !ok {
			return nil, nil
		}
		index := slices.IndexFunc(resolved, func(entry EncryptionKeyEntry) bool { return !entry.From.After(createdAt) })
		if index < 0 || resolved[index].Key == nil {
			return nil, nil
		}
		return worlds.DeriveRunKey(resolved[index].Key, runKeyScope, runID)
	}, nil
}

// parseEncryptionKeysEnv parses the JSON key list of
// WORKFLOW_POSTGRES_ENCRYPTION_KEYS, or returns nil when value is empty.
func parseEncryptionKeysEnv(value string) ([]EncryptionKeyEntry, error) {
	if strings.TrimSpace(value) == "" {
		return nil, nil
	}
	var raw any
	if err := json.Unmarshal([]byte(value), &raw); err != nil {
		return nil, invalidKeys("WORKFLOW_POSTGRES_ENCRYPTION_KEYS is not valid JSON")
	}
	if _, ok := raw.([]any); !ok {
		return nil, invalidKeys("WORKFLOW_POSTGRES_ENCRYPTION_KEYS must be a JSON array of { id, from, key } entries")
	}
	entries := []EncryptionKeyEntry{}
	if err := json.Unmarshal([]byte(value), &entries); err != nil {
		return nil, err
	}
	return entries, nil
}

// parseFrom reads an entry's from: an absolute ISO 8601 time or epoch
// milliseconds.
func parseFrom(id string, raw json.RawMessage) (time.Time, error) {
	var value any
	if err := json.Unmarshal(raw, &value); err == nil {
		switch value := value.(type) {
		case float64:
			return time.UnixMilli(int64(value)).UTC(), nil
		case string:
			if !absoluteTime.MatchString(value) {
				return time.Time{}, invalidKeys(fmt.Sprintf("entry %q: from must be an ISO 8601 time with Z or a UTC offset, such as 2027-01-15T00:00:00Z", id))
			}
			for _, layout := range []string{time.DateOnly, "2006-01-02T15:04Z07:00", time.RFC3339Nano} {
				if from, err := time.Parse(layout, strings.ToUpper(value)); err == nil {
					return from.UTC(), nil
				}
			}
		}
	}
	return time.Time{}, invalidKeys(fmt.Sprintf("entry %q: from is not a valid time", id))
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
		return nil, invalidKeys(fmt.Sprintf("entry %q: key is not base64", id))
	}
	key, err := base64.RawStdEncoding.DecodeString(strings.TrimRight(text, "="))
	if !ok || err != nil || len(key) != rootKeySize {
		return nil, invalidKeys(fmt.Sprintf("entry %q: key must be %d bytes, or null", id, rootKeySize))
	}
	return key, nil
}

// invalidKeys returns the error of a malformed key list.
func invalidKeys(message string) error {
	return errors.New("invalid Postgres World encryption keys: " + message)
}
