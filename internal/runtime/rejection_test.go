package runtime

import (
	"errors"
	"testing"

	"github.com/eriicafes/go-workflow/worlds"
	"github.com/eriicafes/workflow-sdk-native/go/protocol"
)

func TestRejectionErrorWordsKnownCodesWithGoNames(t *testing.T) {
	tests := []struct {
		code   string
		fields map[string]protocol.Value
		want   string
	}{
		{"lock_key_reserved", map[string]protocol.Value{"key": "$x", "prefix": "$"}, `workflow: lock key "$x" has the reserved prefix "$" without LockOptions.AllowReservedKey`},
		{"lock_lease_invalid", map[string]protocol.Value{"leaseTtlMs": uint64(30_000)}, "workflow: LockOptions.Lease must be from a minute to a day, got 30s"},
		{"rate_burst_too_long", map[string]protocol.Value{"burst": uint64(100), "limit": uint64(1), "periodMs": uint64(3_600_000)}, "workflow: RateLimitOptions.Burst of 100 saves up more than a day of 1 calls per 1h0m0s"},
		{"hook_force_without_token", nil, "workflow: HookOptions.Force needs a Token"},
		{"hook_retention_unsupported", map[string]protocol.Value{"option": "minRetention"}, "workflow: the World doesn't support HookOptions.MinRetention"},
		{"attributes_too_large", map[string]protocol.Value{"bytes": uint64(9000), "max": uint64(8192)}, "workflow: attributes take 9000 bytes, over the limit of 8192"},
		// A code without the fields it needs, and one this does not word,
		// keep the native core's message.
		{"lock_key_too_long", nil, "core message"},
		{"attributes_invalid", nil, "core message"},
	}
	for _, test := range tests {
		err := rejectionError(&protocol.CommandReplyRejected{Message: "core message", Code: test.code, Fields: test.fields})
		if err.Error() != test.want {
			t.Errorf("%s = %q, want %q", test.code, err, test.want)
		}
	}
}

func TestRejectionErrorOfStartHookOptionsMatchesErrStartHookOptions(t *testing.T) {
	err := rejectionError(&protocol.CommandReplyRejected{
		Message: "core message",
		Code:    "start_hook_options",
		Fields:  map[string]protocol.Value{"options": []any{"metadata", "minRetention", "experimental_force"}},
	})
	if !errors.Is(err, worlds.ErrStartHookOptions) {
		t.Fatalf("err = %v, want worlds.ErrStartHookOptions", err)
	}
	if want := "workflow: the run's start hook takes no HookOptions.Metadata, HookOptions.MinRetention or HookOptions.Force"; err.Error() != want {
		t.Fatalf("err = %q, want %q", err, want)
	}
}
