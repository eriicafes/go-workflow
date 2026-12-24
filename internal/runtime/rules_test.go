package runtime_test

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/eriicafes/workflow-sdk-native/go/protocol"

	"github.com/eriicafes/go-workflow/internal/runtime"
	"github.com/eriicafes/go-workflow/worlds"
)

// emptyStore answers every read of the World rules with no record.
type emptyStore struct{}

func (emptyStore) Read(context.Context, protocol.RulesRead) (protocol.RulesRecord, error) {
	return protocol.RulesRecord{None: &protocol.RulesRecordNone{}}, nil
}

// TestDecideAnswersWithThePayloadsOfTheCall checks a decision on a call
// with a payload over protocol.ReferencedPayloadSize holds the payload, not
// the reference the rules were sent, and that the call is left as it was,
// so deciding it again holds the payload too.
func TestDecideAnswersWithThePayloadsOfTheCall(t *testing.T) {
	t.Parallel()
	input := []byte(`"` + strings.Repeat("i", protocol.ReferencedPayloadSize) + `"`)
	call, err := runtime.RulesCreateRun(worlds.EventRunCreatedRequest{RunID: worlds.NewRunID(), WorkflowName: "references", Input: input})
	if err != nil {
		t.Fatal(err)
	}
	start := runtime.NewRulesStart(call, time.Now(), "", runtime.RulesLimits{HookRetention: time.Hour})
	for attempt := range 2 {
		decision, err := runtime.Decide(context.Background(), emptyStore{}, start)
		if err != nil {
			t.Fatal(err)
		}
		if decision.Error != nil || len(decision.Events) != 1 {
			t.Fatalf("attempt %d: decision = %+v", attempt, decision)
		}
		event, err := runtime.ToEvent(decision.Events[0])
		if err != nil {
			t.Fatal(err)
		}
		if got := worlds.EventPayload(event); string(got) != string(input) {
			t.Fatalf("attempt %d: run_created input %d bytes, want the %d of the call", attempt, len(got), len(input))
		}
	}
}
