package postgresworld

import (
	"context"
	"testing"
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
