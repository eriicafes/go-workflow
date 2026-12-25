package postgresworld

import (
	"bytes"
	"context"
	"crypto/hkdf"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/eriicafes/go-workflow/worlds"
	"github.com/oklog/ulid/v2"
)

func TestNewResolvesRunKeysFromItsKeyList(t *testing.T) {
	t.Setenv("WORKFLOW_POSTGRES_ENCRYPTION_KEYS", "")
	url, schema := testSchema(t)
	pool := testPool(t, url, schema)
	entries := testKeyList()
	world := testWorld(t, pool, Config{EncryptionKeys: entries})
	runID := runIDAt(t0.Add(day))
	key, err := world.EncryptionKeyForRun(context.Background(), runID, "")
	if err != nil {
		t.Fatal(err)
	}
	if want := resolveKey(t, mustResolver(t, entries), runID); len(key) != 32 || string(key) != string(want) {
		t.Fatalf("key = %x, want %x", key, want)
	}

	t.Setenv("WORKFLOW_POSTGRES_ENCRYPTION_KEYS", `[{"id":"k1"}]`)
	if _, err := New(context.Background(), pool, Config{BaseURL: testBaseURL, Schema: schema}, nil); err == nil {
		t.Fatal("New with a malformed key list succeeded")
	}
}

const day = 24 * time.Hour

var t0 = time.Date(2027, 1, 15, 0, 0, 0, 0, time.UTC)

// SDK: packages/world-postgres/src/encryption.test.ts > createKeyListResolver > stores runs created before the oldest entry unencrypted
func TestSDKEncryptionKeysStoreRunsBeforeTheOldestEntryUnencrypted(t *testing.T) {
	resolve := mustResolver(t, testKeyList())
	if key := resolveKey(t, resolve, runIDAt(t0.Add(-time.Millisecond))); key != nil {
		t.Fatalf("key = %x, want none", key)
	}
}

// SDK: packages/world-postgres/src/encryption.test.ts > createKeyListResolver > uses the newest entry whose from is at or before the run creation time
func TestSDKEncryptionKeysUseTheNewestEntryAtOrBeforeTheRun(t *testing.T) {
	entries := testKeyList()
	resolve := mustResolver(t, entries)
	onlyK1 := mustResolver(t, entries[1:])
	onlyK2 := mustResolver(t, []worlds.EncryptionKeyEntry{{ID: "k2", From: t0, Key: entries[0].Key}})
	early, late := runIDAt(t0), runIDAt(t0.Add(30*day))
	if !bytes.Equal(resolveKey(t, resolve, early), resolveKey(t, onlyK1, early)) {
		t.Fatal("a run at the first entry's from does not use it")
	}
	if !bytes.Equal(resolveKey(t, resolve, late), resolveKey(t, onlyK2, late)) {
		t.Fatal("a run at the second entry's from does not use it")
	}
	if bytes.Equal(resolveKey(t, resolve, late), resolveKey(t, onlyK1, late)) {
		t.Fatal("a later run uses the older entry")
	}
}

// SDK: packages/world-postgres/src/encryption.test.ts > createKeyListResolver > derives a distinct 32-byte key per run, the same in every process
func TestSDKEncryptionKeysDeriveADistinctKeyPerRun(t *testing.T) {
	entries := testKeyList()
	resolve := mustResolver(t, entries)
	a, b := runIDAt(t0.Add(day)), runIDAt(t0.Add(day))
	keyA := resolveKey(t, resolve, a)
	if len(keyA) != 32 {
		t.Fatalf("key is %d bytes, want 32", len(keyA))
	}
	if bytes.Equal(keyA, resolveKey(t, resolve, b)) {
		t.Fatal("two runs share a key")
	}
	if !bytes.Equal(resolveKey(t, mustResolver(t, entries), a), keyA) {
		t.Fatal("another resolver of the same list derives another key")
	}
}

// SDK: packages/world-postgres/src/encryption.test.ts > createKeyListResolver > matches HKDF-SHA256(root, zero salt, "workflow-postgres|<runId>")
func TestSDKEncryptionKeysMatchTheSDKDerivation(t *testing.T) {
	entries := testKeyList()
	runID := runIDAt(t0.Add(day))
	want, err := hkdf.Key(sha256.New, entries[1].Key, make([]byte, 32), "workflow-postgres|"+string(runID), 32)
	if err != nil {
		t.Fatal(err)
	}
	if got := resolveKey(t, mustResolver(t, entries), runID); !bytes.Equal(got, want) {
		t.Fatalf("key = %x, want %x", got, want)
	}
}

// SDK: packages/world-postgres/src/encryption.test.ts > createKeyListResolver > stores runs under a null entry unencrypted and keeps older entries
func TestSDKEncryptionKeysStoreRunsUnderANilEntryUnencrypted(t *testing.T) {
	entries := testKeyList()
	withOff := mustResolver(t, []worlds.EncryptionKeyEntry{{ID: "off", From: t0.Add(10 * day)}, entries[1]})
	if key := resolveKey(t, withOff, runIDAt(t0.Add(10*day))); key != nil {
		t.Fatalf("key = %x, want none", key)
	}
	older := runIDAt(t0.Add(day))
	if !bytes.Equal(resolveKey(t, withOff, older), resolveKey(t, mustResolver(t, entries), older)) {
		t.Fatal("an older run loses its entry")
	}
}

// SDK: packages/world-postgres/src/encryption.test.ts > createKeyListResolver > accepts from as a Date or epoch milliseconds, and raw key bytes
func TestSDKEncryptionKeysReadFromAsEpochMilliseconds(t *testing.T) {
	entries := testKeyList()
	runID := runIDAt(t0.Add(day))
	millis := mustResolver(t, parseKeyList(t, `[{"id":"k1","from":%d,"key":%q}]`, t0.UnixMilli(), base64.StdEncoding.EncodeToString(entries[1].Key)))
	if !bytes.Equal(resolveKey(t, millis, runID), resolveKey(t, mustResolver(t, entries), runID)) {
		t.Fatal("from in epoch milliseconds reads as another time")
	}
}

// SDK: packages/world-postgres/src/encryption.test.ts > createKeyListResolver > reads an ISO from with an offset, or a bare date, as an absolute time
func TestSDKEncryptionKeysReadAnISOFromAsAnAbsoluteTime(t *testing.T) {
	key := base64.StdEncoding.EncodeToString(randomKey(t))
	runID := runIDAt(t0)
	utc := mustResolver(t, parseKeyList(t, `[{"id":"k1","from":%d,"key":%q}]`, t0.UnixMilli(), key))
	for _, from := range []string{"2027-01-15", "2027-01-15T00:00:00Z", "2027-01-15T01:00:00+01:00", "2027-01-15t00:00z"} {
		resolve := mustResolver(t, parseKeyList(t, `[{"id":"k1","from":%q,"key":%q}]`, from, key))
		if !bytes.Equal(resolveKey(t, resolve, runID), resolveKey(t, utc, runID)) {
			t.Fatalf("from %s reads as another time", from)
		}
		if got := resolveKey(t, resolve, runIDAt(t0.Add(-time.Millisecond))); got != nil {
			t.Fatalf("from %s covers an earlier run", from)
		}
	}
}

// SDK: packages/world-postgres/src/encryption.test.ts > createKeyListResolver > stores IDs without a ULID time unencrypted
func TestSDKEncryptionKeysStoreIDsWithoutAULIDTimeUnencrypted(t *testing.T) {
	resolve := mustResolver(t, testKeyList())
	for _, runID := range []worlds.RunID{"wrun_test", "not-a-run-id"} {
		if key := resolveKey(t, resolve, runID); key != nil {
			t.Fatalf("key of %s = %x, want none", runID, key)
		}
	}
}

// SDK: packages/world-postgres/src/encryption.test.ts > createKeyListResolver > rejects %s
func TestSDKEncryptionKeysRejectAMalformedList(t *testing.T) {
	key := base64.StdEncoding.EncodeToString(randomKey(t))
	short := base64.StdEncoding.EncodeToString(randomKey(t)[:16])
	ms := t0.UnixMilli()
	for name, list := range map[string]string{
		"a key that is not base64":    `[{"id":"k","from":1,"key":"not base64!"}]`,
		"a key that is not 32 bytes":  `[{"id":"k","from":1,"key":"` + short + `"}]`,
		"a missing key":               `[{"id":"k","from":1}]`,
		"an invalid from":             `[{"id":"k","from":"soon","key":"` + key + `"}]`,
		"a from without a timezone":   `[{"id":"k","from":"2027-01-15T00:00:00","key":"` + key + `"}]`,
		"a from in a non-ISO format":  `[{"id":"k","from":"Jan 15 2027","key":"` + key + `"}]`,
		"a missing id":                `[{"from":1,"key":"` + key + `"}]`,
		"a duplicate id":              `[{"id":"k","from":1,"key":"` + key + `"},{"id":"k","from":2,"key":"` + key + `"}]`,
		"a duplicate from":            `[{"id":"a","from":` + jsonNumber(ms) + `,"key":"` + key + `"},{"id":"b","from":"2027-01-15","key":"` + key + `"}]`,
		"an entry that is not object": `[1]`,
	} {
		entries, err := keyList.Parse(list)
		if err == nil {
			_, err = keyList.Resolver(entries)
		}
		if err == nil || !strings.Contains(err.Error(), "invalid Postgres World encryption keys") {
			t.Errorf("%s: err = %v, want an invalid key list", name, err)
		}
	}
	if _, err := keyList.Resolver([]worlds.EncryptionKeyEntry{{ID: "k", From: t0, Key: make([]byte, 16)}}); err == nil {
		t.Error("a 16-byte Key is accepted")
	}
}

// SDK: packages/world-postgres/src/encryption.test.ts > parseEncryptionKeysEnv > treats an unset or blank variable as no keys
func TestSDKEncryptionKeysTreatABlankVariableAsNoKeys(t *testing.T) {
	for _, value := range []string{"", "  "} {
		if entries, err := keyList.Parse(value); entries != nil || err != nil {
			t.Fatalf("%q: entries = %v err = %v, want none", value, entries, err)
		}
	}
}

// SDK: packages/world-postgres/src/encryption.test.ts > parseEncryptionKeysEnv > rejects invalid JSON and non-array values
func TestSDKEncryptionKeysRejectInvalidJSONAndNonArrays(t *testing.T) {
	if _, err := keyList.Parse("[{"); err == nil || !strings.Contains(err.Error(), "not valid JSON") {
		t.Fatalf("err = %v, want not valid JSON", err)
	}
	if _, err := keyList.Parse(`{"id":"k"}`); err == nil || !strings.Contains(err.Error(), "JSON array") {
		t.Fatalf("err = %v, want a JSON array", err)
	}
}

// SDK: packages/world-postgres/src/encryption.test.ts > toWorldKeyFunction > passes both call shapes to the resolver as a run ID and deploymentId
func TestSDKEncryptionKeyFuncReceivesTheRunIDAndDeploymentID(t *testing.T) {
	t.Setenv("WORKFLOW_POSTGRES_ENCRYPTION_KEYS", "")
	var calls []string
	resolve, err := encryptionKeyFunc(Config{EncryptionKeyFunc: func(_ context.Context, runID worlds.RunID, deploymentID string) ([]byte, error) {
		calls = append(calls, string(runID)+" "+deploymentID)
		return make([]byte, 32), nil
	}})
	if err != nil {
		t.Fatal(err)
	}
	world := &World{encryptionKey: resolve}
	if _, err := world.EncryptionKeyForRun(context.Background(), "wrun_a", "v1"); err != nil {
		t.Fatal(err)
	}
	if len(calls) != 1 || calls[0] != "wrun_a v1" {
		t.Fatalf("calls = %q", calls)
	}
}

// SDK: packages/world-postgres/src/encryption.test.ts > createWorld encryption configuration > has no getEncryptionKeyForRun without keys or a callback
func TestSDKEncryptionKeysLeaveRunsUnencryptedWithoutKeys(t *testing.T) {
	t.Setenv("WORKFLOW_POSTGRES_ENCRYPTION_KEYS", "")
	resolve, err := encryptionKeyFunc(Config{})
	if err != nil || resolve != nil {
		t.Fatalf("resolve set = %v err = %v, want none", resolve != nil, err)
	}
	key, err := (&World{}).EncryptionKeyForRun(context.Background(), runIDAt(t0), "")
	if key != nil || err != nil {
		t.Fatalf("key = %x err = %v, want none", key, err)
	}
}

// SDK: packages/world-postgres/src/encryption.test.ts > createWorld encryption configuration > reads WORKFLOW_POSTGRES_ENCRYPTION_KEYS even when a config is passed
func TestSDKEncryptionKeysReadTheEnvironment(t *testing.T) {
	key := base64.StdEncoding.EncodeToString(randomKey(t))
	t.Setenv("WORKFLOW_POSTGRES_ENCRYPTION_KEYS", `[{"id":"k1","from":`+jsonNumber(t0.UnixMilli())+`,"key":"`+key+`"}]`)
	resolve, err := encryptionKeyFunc(Config{Schema: "custom"})
	if err != nil {
		t.Fatal(err)
	}
	if got := resolveKey(t, resolve, runIDAt(t0)); len(got) != 32 {
		t.Fatalf("key = %x, want 32 bytes", got)
	}
}

// SDK: packages/world-postgres/src/encryption.test.ts > createWorld encryption configuration > uses a getEncryptionKeyForRun callback
func TestSDKEncryptionKeysUseAnEncryptionKeyFunc(t *testing.T) {
	t.Setenv("WORKFLOW_POSTGRES_ENCRYPTION_KEYS", "")
	want := bytes.Repeat([]byte{7}, 32)
	resolve, err := encryptionKeyFunc(Config{EncryptionKeyFunc: func(context.Context, worlds.RunID, string) ([]byte, error) { return want, nil }})
	if err != nil {
		t.Fatal(err)
	}
	if got := resolveKey(t, resolve, "wrun_x"); !bytes.Equal(got, want) {
		t.Fatalf("key = %x, want %x", got, want)
	}
}

// SDK: packages/world-postgres/src/encryption.test.ts > createWorld encryption configuration > refuses to start with a malformed key list or with a callback and keys
func TestSDKEncryptionKeysRefuseAMalformedListOrAFuncAndKeys(t *testing.T) {
	t.Setenv("WORKFLOW_POSTGRES_ENCRYPTION_KEYS", `[{"id":"k1"}]`)
	if _, err := encryptionKeyFunc(Config{}); err == nil || !strings.Contains(err.Error(), "invalid Postgres World encryption keys") {
		t.Fatalf("err = %v, want an invalid key list", err)
	}
	t.Setenv("WORKFLOW_POSTGRES_ENCRYPTION_KEYS", "")
	_, err := encryptionKeyFunc(Config{
		EncryptionKeys:    testKeyList(),
		EncryptionKeyFunc: func(context.Context, worlds.RunID, string) ([]byte, error) { return nil, nil },
	})
	if err == nil || !strings.Contains(err.Error(), "not both") {
		t.Fatalf("err = %v, want not both", err)
	}
}

// testKeyList returns two root keys, k2 from 30 days after t0 and k1 from t0,
// newest first.
func testKeyList() []worlds.EncryptionKeyEntry {
	return []worlds.EncryptionKeyEntry{
		{ID: "k2", From: t0.Add(30 * day), Key: randomKey(nil)},
		{ID: "k1", From: t0, Key: randomKey(nil)},
	}
}

func mustResolver(t *testing.T, entries []worlds.EncryptionKeyEntry) worlds.EncryptionKeyFunc {
	t.Helper()
	resolve, err := keyList.Resolver(entries)
	if err != nil {
		t.Fatal(err)
	}
	return resolve
}

func resolveKey(t *testing.T, resolve worlds.EncryptionKeyFunc, runID worlds.RunID) []byte {
	t.Helper()
	key, err := resolve(context.Background(), runID, "")
	if err != nil {
		t.Fatal(err)
	}
	return key
}

func parseKeyList(t *testing.T, format string, args ...any) []worlds.EncryptionKeyEntry {
	t.Helper()
	var entries []worlds.EncryptionKeyEntry
	if err := json.Unmarshal([]byte(fmt.Sprintf(format, args...)), &entries); err != nil {
		t.Fatal(err)
	}
	return entries
}

func runIDAt(at time.Time) worlds.RunID {
	return worlds.RunID("wrun_" + ulid.MustNew(ulid.Timestamp(at), rand.Reader).String())
}

func randomKey(t *testing.T) []byte {
	key := make([]byte, 32)
	if _, err := rand.Read(key); err != nil && t != nil {
		t.Fatal(err)
	}
	return key
}

func jsonNumber(value int64) string {
	return fmt.Sprintf("%d", value)
}
