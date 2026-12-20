package localworld

import (
	"context"
	"testing"
	"time"

	"github.com/eriicafes/go-workflow/worlds"
)

// SDK: packages/world-local/src/storage/locks.test.ts > locks on the Local World > keeps each tag (project and environment) to its own keys
func TestSDKLockKeysAreKeptToTheirTag(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	tenantA := storageWorld(t, Config{Dir: dir, Tag: "tenant-a"})
	tenantB := storageWorld(t, Config{Dir: dir, Tag: "tenant-b"})
	untagged := storageWorld(t, Config{Dir: dir})
	a := startedRun(t, tenantA)
	for world, runID := range map[*World]worlds.RunID{tenantA: a, tenantB: startedRun(t, tenantB), untagged: startedRun(t, untagged)} {
		held, err := writeInBand(t, world, runID, lockCreated(t, "lock_a", "db", time.Hour))
		if err != nil || held.EventType != worlds.EventTypeLockAcquired {
			t.Fatalf("tag %q = %+v err=%v, want lock_acquired", world.tag, held, err)
		}
	}
	if waiting, err := writeInBand(t, tenantA, a, lockCreated(t, "lock_b", "db", time.Hour)); err != nil || waiting.EventType != worlds.EventTypeLockCreated {
		t.Fatalf("second call of tenant-a = %+v err=%v, want lock_created", waiting, err)
	}
	for _, tag := range []string{"tenant-a", "tenant-b", ""} {
		var state worlds.LockKeyState
		if err := untagged.read(context.Background(), func(s *store) error {
			var err error
			state, err = s.getLockState("db", tag)
			return err
		}); err != nil {
			t.Fatal(err)
		}
		if state.LastToken != 1 {
			t.Errorf("tag %q has token %d, want 1", tag, state.LastToken)
		}
	}
}
