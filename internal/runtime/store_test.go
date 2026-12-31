package runtime_test

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/eriicafes/workflow-sdk-native/go/protocol"

	"github.com/eriicafes/go-workflow/internal/runtime"
	"github.com/eriicafes/go-workflow/internal/testsupport"
	"github.com/eriicafes/go-workflow/worlds"
)

// TestCallCommitsThePayloadsOfTheCall checks a call session commits the
// call's payload, and commits it again when it decides the call again after
// a conflict.
func TestCallCommitsThePayloadsOfTheCall(t *testing.T) {
	t.Parallel()
	input := []byte(`"` + strings.Repeat("i", 4096) + `"`)
	call, err := runtime.RulesCreateRun(worlds.EventsCreateRunInput{RunID: worlds.NewRunID(), WorkflowName: "references", Input: input})
	if err != nil {
		t.Fatal(err)
	}
	store := &emptyStore{}
	if _, _, err := runtime.Call(context.Background(), store, call); err != nil {
		t.Fatal(err)
	}
	if len(store.commits) != 2 {
		t.Fatalf("%d commits, want the one that conflicted and the one decided again", len(store.commits))
	}
	for attempt, commit := range store.commits {
		if len(commit.Events) != 1 {
			t.Fatalf("attempt %d: commit = %+v", attempt, commit)
		}
		event, err := runtime.ToEvent(commit.Events[0])
		if err != nil {
			t.Fatal(err)
		}
		if got := worlds.EventPayload(event); string(got) != string(input) {
			t.Fatalf("attempt %d: run_created input %d bytes, want the %d of the call", attempt, len(got), len(input))
		}
	}
}

// A Store may run a call's transaction again, as after a deadlock. The call
// is then decided again from the records the last transaction read.
func TestCallOnAStoreThatRunsItsTransactionAgain(t *testing.T) {
	t.Parallel()
	call, err := runtime.RulesCreateRun(worlds.EventsCreateRunInput{RunID: worlds.NewRunID(), WorkflowName: "again", Input: []byte(`[]`)})
	if err != nil {
		t.Fatal(err)
	}
	store := &rerunStore{AppendOnlyWorld: testsupport.New(t, nil, testsupport.HoldQueue())}
	defer store.Close()
	if _, _, err := runtime.Call(context.Background(), store, call); err != nil {
		t.Fatal(err)
	}
	// The first transaction, run twice, conflicts, and the second commits.
	if transactions, unread := store.transactions.Load(), store.unread.Load(); transactions != 2 || unread != 0 {
		t.Fatalf("%d transactions, %d decided from another's reads; want 2 and 0", transactions, unread)
	}
}

// emptyStore is a Store that holds no record. Its first commit conflicts.
type emptyStore struct {
	commits []protocol.StoreCommit
}

func (*emptyStore) StoreConfig() worlds.StoreConfig {
	return worlds.StoreConfig{Limits: worlds.StoreLimits{HookRetention: time.Hour}}
}

func (s *emptyStore) Transact(_ context.Context, write func(worlds.StoreReader) (protocol.StoreCommit, error)) error {
	commit, err := write(func(reads []protocol.RulesRead) ([]protocol.RulesRecord, error) {
		records := make([]protocol.RulesRecord, len(reads))
		for i := range records {
			records[i] = protocol.RulesRecord{None: &protocol.RulesRecordNone{}}
		}
		return records, nil
	})
	if err != nil {
		return err
	}
	s.commits = append(s.commits, commit)
	if len(s.commits) == 1 {
		return worlds.ErrStoreConflict
	}
	return nil
}
