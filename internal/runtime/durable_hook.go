package runtime

import (
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/eriicafes/go-workflow/worlds"
	"github.com/eriicafes/workflow-sdk-native/go/protocol"
)

type (
	// DurableHookOptions holds the arguments to DurableHook. An empty Token
	// is drawn from the run's seed.
	DurableHookOptions struct {
		Execution    *Execution
		Token        string
		IsWebhook    bool
		Metadata     []byte
		MinRetention time.Duration
		Force        bool
		// System marks a hook the SDK makes for itself, recorded as isSystem.
		System bool
	}

	// DurableHookResult is the hook DurableHook declared, or the error
	// declaring it failed with.
	DurableHookResult struct {
		HookID worlds.HookID
		Token  string
		Err    error
	}

	// HookState is what the jobs applied so far say of a hook.
	HookState struct {
		// Created reports that the hook's creation or conflict is applied.
		Created bool
		// Conflict is the run holding the token of a hook that conflicted.
		Conflict worlds.RunID
		// ForceUnsupported is the message a forced hook's conflict fails
		// with when the World does not support forcing.
		ForceUnsupported string
		// Payloads are the payloads the hook received, in order.
		Payloads [][]byte
		// ClaimedBy is the hook that took the token, once applied.
		ClaimedBy *worlds.HookClaimedFrom
	}
)

// DurableHook declares the next hook. The native core records it when the
// workflow waits, and replays its creation, payloads and loss of its token as
// jobs.
func DurableHook(options DurableHookOptions) DurableHookResult {
	execution := options.Execution
	if err := execution.LeaseLost(); err != nil {
		return DurableHookResult{Token: options.Token, Err: err}
	}
	command := &protocol.CommandCreateHook{Webhook: options.IsWebhook, Metadata: options.Metadata, Force: options.Force, System: options.System}
	if options.Token != "" {
		command.Token = &options.Token
	}
	if options.MinRetention > 0 {
		until := timestampOf(execution.Now().Add(options.MinRetention))
		command.TokenRetentionUntil = &until
	}
	reply := execution.command(protocol.Command{CreateHook: command})
	if reply.Rejected != nil {
		return DurableHookResult{Token: options.Token, Err: worlds.FatalError{Cause: rejectedHook(reply.Rejected.Message)}}
	}
	if reply.HookCreated == nil {
		panic(execution.exit(deliveryError{cause: fmt.Errorf("%w: native core created no hook", worlds.ErrInternal)}))
	}
	return DurableHookResult{HookID: worlds.HookID(reply.HookCreated.HookID), Token: reply.HookCreated.Token}
}

// AwaitHookCreation tells the native core the workflow waits on the hook's
// creation, so a delivery that records it replays again to deliver it.
func AwaitHookCreation(execution *Execution, hookID worlds.HookID) {
	execution.command(protocol.Command{AwaitHookCreation: &protocol.CommandAwaitHookCreation{HookID: protocol.HookID(hookID)}})
}

// DurableDisposeHook releases the hook's token.
func DurableDisposeHook(execution *Execution, hookID worlds.HookID) {
	execution.command(protocol.Command{DisposeHook: &protocol.CommandDisposeHook{HookID: protocol.HookID(hookID)}})
}

// Hook returns the hook's state as of the jobs applied.
func (e *Execution) Hook(hookID worlds.HookID) HookState {
	id := string(hookID)
	state := HookState{Created: e.Settled(hookCreationID(id)), Conflict: e.conflicts[id], ForceUnsupported: e.forceUnsupported[id], Payloads: e.received[id]}
	if claim, ok := e.claims[id]; ok {
		state.ClaimedBy = &worlds.HookClaimedFrom{RunID: worlds.RunID(claim.RunID), HookID: worlds.HookID(claim.HookID)}
	}
	return state
}

// HookCreationID is the settlement ID of a hook's creation or conflict.
func HookCreationID(hookID worlds.HookID) string { return hookCreationID(string(hookID)) }

// HookPayloadID is the settlement ID of a hook's nth payload, from 1.
func HookPayloadID(hookID worlds.HookID, n int) string { return hookPayloadID(string(hookID), n) }

// HookClaimedID is the settlement ID of a hook's loss of its token.
func HookClaimedID(hookID worlds.HookID) string { return hookClaimedID(string(hookID)) }

// startHookOptionsPrefix starts the Workflow SDK's startHookOptionsError
// message, which the native core rejects a hook with when it sets options on
// the run's start hook.
const startHookOptionsPrefix = "`createHook()` was called with this run's start token"

// rejectedHook returns the error of a hook the native core rejected with
// message, matching worlds.ErrStartHookOptions for start hook options.
func rejectedHook(message string) error {
	if strings.HasPrefix(message, startHookOptionsPrefix) {
		return startHookOptionsError(message)
	}
	return errors.New(message)
}

// startHookOptionsError matches worlds.ErrStartHookOptions.
type startHookOptionsError string

func (e startHookOptionsError) Error() string { return string(e) }

func (e startHookOptionsError) Is(target error) bool { return target == worlds.ErrStartHookOptions }
