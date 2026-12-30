package testingworld

import (
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"maps"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/eriicafes/go-workflow/worlds"
	"github.com/eriicafes/workflow-sdk-native/go/protocol"
	"github.com/oklog/ulid/v2"
)

func conformHookTokens(t *testing.T, world worlds.World) {
	ctx := context.Background()
	// The run's trace carrier is copied into its hooks' resume context.
	carrier := map[string]string{"traceparent": "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01"}
	runID := conformRunID("hooks")
	if _, err := world.EventsCreateRun(ctx, worlds.EventsCreateRunInput{RunID: runID, WorkflowName: "conformance", Input: []byte(`"input"`), ExecutionContext: map[string]any{worlds.ExecutionContextTraceCarrier: map[string]any{"traceparent": carrier["traceparent"]}}}); err != nil {
		t.Fatalf("EventsCreateRun: %v", err)
	}
	other := conformCreateRun(t, world, "hooks_other")
	token := fmt.Sprintf("token-%d", time.Now().UnixNano())

	_, err := world.EventsCreate(ctx, worlds.EventsCreateInput{RunID: runID, Event: conformEvent(t, worlds.EventTypeHookCreated, "hook_x", protocol.HookCreatedData{Token: ""})})
	conformExpect(t, err, worlds.ErrEventInvalid, "claim without token")
	_, err = conformClaim(world, "wrun_missing", "hook_x", token, false)
	conformExpect(t, err, worlds.ErrRunNotFound, "claim for missing run")

	zero := 0
	claimed, err := world.EventsCreate(ctx, worlds.EventsCreateInput{RunID: runID, Event: conformEvent(t, worlds.EventTypeHookCreated, "hook_a", conformHookData(token, false, 0)), EventCount: &zero})
	if err != nil {
		t.Fatal(err)
	}
	if claimed.EventID != worlds.EventIDForSlot(2) || claimed.EventType != worlds.EventTypeHookCreated || claimed.Allocated != 0 || claimed.Hook == nil || claimed.Hook.ResumeContext.WorkflowName != "conformance" || claimed.Hook.ClaimedFrom != nil || len(claimed.Events) != 0 {
		t.Fatalf("claim = %#v", claimed)
	}
	hook, err := world.HooksGet(ctx, worlds.HooksGetInput{HookID: "hook_a"})
	if err != nil || hook.RunID != runID || hook.ResumeContext.WorkflowName != "conformance" || !maps.Equal(hook.ResumeContext.TraceCarrier, carrier) || hook.Token != token || string(hook.Metadata) != "meta" || hook.CreatedAt.IsZero() {
		t.Fatalf("hook = %#v err=%v", hook, err)
	}
	stripped, err := world.HooksGet(ctx, worlds.HooksGetInput{HookID: "hook_a", ResolveData: worlds.ResolveDataNone})
	if err != nil || stripped.Metadata != nil || stripped.ResumeContext.WorkflowName != "conformance" {
		t.Fatalf("ResolveDataNone hook = %#v err=%v", stripped, err)
	}
	byToken, err := world.HooksGetByToken(ctx, worlds.HooksGetByTokenInput{Token: token})
	if err != nil || byToken.HookID != "hook_a" || byToken.ResumeContext.WorkflowName != "conformance" || !maps.Equal(byToken.ResumeContext.TraceCarrier, carrier) {
		t.Fatalf("hook by token = %#v err=%v", byToken, err)
	}
	_, err = world.HooksGet(ctx, worlds.HooksGetInput{HookID: "hook_missing"})
	conformExpectType[*worlds.HookNotFoundError](t, err, "missing hook")
	_, err = world.HooksGetByToken(ctx, worlds.HooksGetByTokenInput{Token: "token-missing"})
	conformExpectType[*worlds.HookNotFoundError](t, err, "missing token")

	conflict, err := conformClaim(world, other, "hook_b", token, false)
	var data protocol.HookConflictData
	if err != nil || conflict.EventType != worlds.EventTypeHookConflict || protocol.Unmarshal(conflict.Data, &data) != nil || worlds.RunID(data.ConflictingRunID) != runID {
		t.Fatalf("conflict = %#v, %v", conflict, err)
	}
	// A conflict records the token and the run holding it, and nothing else
	// of the hook that was refused.
	var recorded map[string]any
	if err := protocol.Unmarshal(conflict.Data, &recorded); err != nil || len(recorded) != 2 || recorded["token"] != token || recorded["conflictingRunId"] != string(runID) {
		t.Fatalf("conflict data = %s, %v", conflict.Data, err)
	}

	// Only a World records a conflict: a caller's is refused.
	_, err = world.EventsCreate(ctx, worlds.EventsCreateInput{RunID: other, Event: conformEvent(t, worlds.EventTypeHookConflict, "hook_caller", map[string]string{"token": token, "conflictingRunId": string(runID)})})
	conformExpect(t, err, worlds.ErrEventInvalid, "caller-written hook_conflict")

	// A hook the framework creates for itself reads as a system hook.
	system := conformHookData(token+"-system", false, 0)
	system.IsSystem = true
	if _, err := world.EventsCreate(ctx, worlds.EventsCreateInput{RunID: runID, Event: conformEvent(t, worlds.EventTypeHookCreated, "hook_system", system)}); err != nil {
		t.Fatal(err)
	}
	if hook, err := world.HooksGet(ctx, worlds.HooksGetInput{HookID: "hook_system"}); err != nil || !hook.IsSystem || byToken.IsSystem {
		t.Fatalf("system hook = %#v err=%v", hook, err)
	}
	if _, err := world.EventsCreate(ctx, worlds.EventsCreateInput{RunID: runID, Event: conformEvent(t, worlds.EventTypeHookDisposed, "hook_system", nil)}); err != nil {
		t.Fatal(err)
	}

	second := token + "-second"
	if _, err := conformClaim(world, runID, "hook_c", second, false); err != nil {
		t.Fatal(err)
	}
	conformAppend(t, world, runID, worlds.EventTypeHookReceived, "hook_c", conformReceived(t, map[string]any{"request": map[string]any{"method": "hello"}, "response": map[string]any{"status": 42}}))
	plainHook, err := world.HooksGetByToken(ctx, worlds.HooksGetByTokenInput{Token: second})
	if err != nil || plainHook.HookID != "hook_c" {
		t.Fatalf("ordinary payload was interpreted as webhook metadata: %#v err=%v", plainHook, err)
	}
	if _, err := conformClaim(world, other, "hook_d", token+"-other", false); err != nil {
		t.Fatal(err)
	}
	hooks, err := world.HooksList(ctx, worlds.HooksListInput{RunID: runID})
	if err != nil || len(hooks.Data) != 2 || hooks.Data[0].HookID != "hook_a" || hooks.Data[1].HookID != "hook_c" {
		t.Fatalf("hooks of run = %#v err=%v", hooks, err)
	}
	first, err := world.HooksList(ctx, worlds.HooksListInput{RunID: runID, Pagination: worlds.PaginationOptions{Limit: 1}})
	if err != nil || len(first.Data) != 1 || !first.HasMore {
		t.Fatalf("first hook page = %#v err=%v", first, err)
	}
	next, err := world.HooksList(ctx, worlds.HooksListInput{RunID: runID, Pagination: worlds.PaginationOptions{Limit: 1, Cursor: first.Cursor}})
	if err != nil || len(next.Data) != 1 || next.Data[0].HookID != "hook_c" || next.HasMore {
		t.Fatalf("second hook page = %#v err=%v", next, err)
	}

	conformAppend(t, world, runID, worlds.EventTypeHookDisposed, "hook_a", nil)
	_, err = world.HooksGetByToken(ctx, worlds.HooksGetByTokenInput{Token: token})
	conformExpectType[*worlds.HookNotFoundError](t, err, "disposed token")
	// A disposed hook is deleted.
	_, err = world.HooksGet(ctx, worlds.HooksGetInput{HookID: "hook_a"})
	conformExpectType[*worlds.HookNotFoundError](t, err, "disposed hook")
	if hooks, err := world.HooksList(ctx, worlds.HooksListInput{RunID: runID}); err != nil || len(hooks.Data) != 1 || hooks.Data[0].HookID != "hook_c" {
		t.Fatalf("hooks of run after disposal = %#v err=%v", hooks, err)
	}
	if _, err := conformClaim(world, other, "hook_b", token, false); err != nil {
		t.Fatalf("claim released token: %v", err)
	}

	conformAppend(t, world, runID, worlds.EventTypeRunCompleted, "", nil)
	// The run's hooks without a retained token end with it.
	_, err = world.HooksGet(ctx, worlds.HooksGetInput{HookID: "hook_c"})
	conformExpectType[*worlds.HookNotFoundError](t, err, "hook of an ended run")
	_, err = conformClaim(world, runID, "hook_e", token+"-terminal", false)
	conformExpectType[*worlds.RunExpiredError](t, err, "claim from terminal run")
}

func conformHooksForce(t *testing.T, world worlds.World) {
	ctx := context.Background()
	owner := conformCreateRun(t, world, "force_owner")
	claimant := conformCreateRun(t, world, "force_claimant")
	token := fmt.Sprintf("force-%d", time.Now().UnixNano())
	if _, err := conformClaim(world, owner, "hook_owner", token, false); err != nil {
		t.Fatal(err)
	}
	forced, err := conformClaim(world, claimant, "hook_claimant", token, true)
	if err != nil {
		t.Fatal(err)
	}
	if forced.Hook == nil || forced.Hook.ClaimedFrom == nil || forced.Hook.ClaimedFrom.RunID != owner || forced.EventType != worlds.EventTypeHookCreated || forced.Allocated != 0 {
		t.Fatalf("forced claim = %#v", forced)
	}
	// The claim names the run it took the token from by what wakes it.
	if from := forced.Hook.ClaimedFrom; from.WorkflowName != "conformance" || from.RunSpecVersion != worlds.MintedSpecVersion(world.Capabilities()) {
		t.Fatalf("claimed from = %#v, want the owner run's workflow and spec version", from)
	}
	events := conformAllEvents(t, world, owner)
	last := events[len(events)-1]
	var disposed protocol.HookDisposedData
	if last.EventType != worlds.EventTypeHookDisposed || last.CorrelationID != "hook_owner" || protocol.Unmarshal(last.Data, &disposed) != nil ||
		disposed.ForceClaimedBy == nil || worlds.RunID(disposed.ForceClaimedBy.RunID) != claimant || disposed.ForceClaimedBy.HookID != "hook_claimant" {
		t.Fatalf("owner events = %#v", events)
	}
	hook, err := world.HooksGetByToken(ctx, worlds.HooksGetByTokenInput{Token: token})
	if err != nil || hook.HookID != "hook_claimant" || hook.RunID != claimant {
		t.Fatalf("token owner after force = %#v err=%v", hook, err)
	}
	// A takeover within one run returns the induced disposal in the delta and
	// advances the fence by what it allocated: the claim, as the SDK's Local
	// World counts it, or the disposal too.
	seen, fence := 2, 1
	self, err := world.EventsCreate(ctx, worlds.EventsCreateInput{RunID: claimant, Event: conformEvent(t, worlds.EventTypeHookCreated, "hook_self", protocol.HookCreatedData{Token: token, Force: true}), EventCount: &seen, InBand: true, ExpectedSeqInBand: new(fence)})
	if err != nil || (self.Allocated != 1 && self.Allocated != 2) || conformSnapshot(t, world, claimant).SeqInBand != fence+self.Allocated || len(self.Events) != 1 || self.Events[0].EventType != worlds.EventTypeHookDisposed || self.Events[0].CorrelationID != "hook_claimant" {
		t.Fatalf("same-run takeover = %#v err=%v", self, err)
	}

	conformAppend(t, world, claimant, worlds.EventTypeRunFailed, "", nil)
	late := conformCreateRun(t, world, "force_late")
	takeover, err := conformClaim(world, late, "hook_late", token, true)
	if err != nil || takeover.EventType != worlds.EventTypeHookCreated {
		t.Fatalf("force over terminal owner = %#v err=%v", takeover, err)
	}
	if events := conformAllEvents(t, world, claimant); events[len(events)-1].EventType != worlds.EventTypeRunFailed {
		t.Fatal("terminal owner received an additional event")
	}

	// A claim of a token a finished run retains names that run without its
	// workflow, so nothing wakes it, and records nothing in its log.
	retained := fmt.Sprintf("force-retained-%d", time.Now().UnixNano())
	finished := conformCreateRun(t, world, "force_finished")
	conformAppend(t, world, finished, worlds.EventTypeHookCreated, "hook_finished", conformHookData(retained, false, time.Hour))
	conformAppend(t, world, finished, worlds.EventTypeRunCompleted, "", nil)
	before := len(conformAllEvents(t, world, finished))
	taker := conformCreateRun(t, world, "force_taker")
	taken, err := conformClaim(world, taker, "hook_taker", retained, true)
	if err != nil || taken.EventType != worlds.EventTypeHookCreated || taken.Hook == nil || taken.Hook.ClaimedFrom == nil {
		t.Fatalf("force over a finished owner's retained token = %#v err=%v", taken, err)
	}
	if from := taken.Hook.ClaimedFrom; from.RunID != finished || from.HookID != "hook_finished" || from.WorkflowName != "" || from.DeploymentID != "" || from.RunSpecVersion != 0 {
		t.Fatalf("claimed from a finished owner = %#v, want only its run and hook", from)
	}
	if after := len(conformAllEvents(t, world, finished)); after != before {
		t.Fatalf("finished owner's log grew from %d to %d events", before, after)
	}
}

func conformHooksRetention(t *testing.T, world worlds.World) {
	ctx := context.Background()
	runID := conformCreateRun(t, world, "retention")
	plain := fmt.Sprintf("plain-%d", time.Now().UnixNano())
	if _, err := conformClaim(world, runID, "hook_plain", plain, false); err != nil {
		t.Fatal(err)
	}
	conformAppend(t, world, runID, worlds.EventTypeHookReceived, "hook_plain", conformReceived(t, []byte(`{"value":1}`)))
	hook, err := world.HooksGet(ctx, worlds.HooksGetInput{HookID: "hook_plain"})
	if err != nil || hook.HookID != "hook_plain" {
		t.Fatalf("received hook = %#v err=%v", hook, err)
	}
	_, err = world.HooksGetByToken(ctx, worlds.HooksGetByTokenInput{Token: plain})
	if err != nil {
		t.Fatalf("active hook released on receive: %v", err)
	}

	retained := fmt.Sprintf("retained-%d", time.Now().UnixNano())
	if _, err := world.EventsCreate(ctx, worlds.EventsCreateInput{RunID: runID, Event: conformEvent(t, worlds.EventTypeHookCreated, "hook_retained", conformHookData(retained, false, 300*time.Millisecond))}); err != nil {
		t.Fatal(err)
	}
	conformAppend(t, world, runID, worlds.EventTypeHookReceived, "hook_retained", nil)
	hook, err = world.HooksGetByToken(ctx, worlds.HooksGetByTokenInput{Token: retained})
	if err != nil || hook.TokenRetentionUntil == nil || !hook.TokenRetentionUntil.After(time.Now()) {
		t.Fatalf("retained hook = %#v err=%v", hook, err)
	}
	other := conformCreateRun(t, world, "retention_other")
	conflict, err := conformClaim(world, other, "hook_other", retained, false)
	if err != nil || conflict.EventType != worlds.EventTypeHookConflict {
		t.Fatalf("retained conflict = %#v, %v", conflict, err)
	}
	time.Sleep(400 * time.Millisecond)
	if _, err := world.HooksGetByToken(ctx, worlds.HooksGetByTokenInput{Token: retained}); err != nil {
		t.Fatalf("active hook expired: %v", err)
	}
	conformAppend(t, world, runID, worlds.EventTypeRunCompleted, "", nil)
	_, err = world.HooksGetByToken(ctx, worlds.HooksGetByTokenInput{Token: retained})
	conformExpectType[*worlds.HookNotFoundError](t, err, "expired retained token")
	// A finished run's hook is not read once its retention lapsed, by ID or
	// in a list.
	_, err = world.HooksGet(ctx, worlds.HooksGetInput{HookID: "hook_retained"})
	conformExpectType[*worlds.HookNotFoundError](t, err, "hook of an expired retained token")
	if page, err := world.HooksList(ctx, worlds.HooksListInput{RunID: runID}); err != nil || len(page.Data) != 0 {
		t.Fatalf("hooks of a finished run past their retention = %+v err = %v, want none", page.Data, err)
	}
	if _, err := conformClaim(world, other, "hook_other", retained, false); err != nil {
		t.Fatalf("claim expired token: %v", err)
	}
}

func conformWebhooks(t *testing.T, world worlds.World) {
	ctx := context.Background()
	runID := conformCreateRun(t, world, "webhooks")
	token := fmt.Sprintf("webhook-%d", time.Now().UnixNano())
	if _, err := world.EventsCreate(ctx, worlds.EventsCreateInput{RunID: runID, Event: conformEvent(t, worlds.EventTypeHookCreated, "hook_web", conformHookData(token, true, 0))}); err != nil {
		t.Fatal(err)
	}
	hook, err := world.HooksGetByToken(ctx, worlds.HooksGetByTokenInput{Token: token})
	if err != nil || !hook.IsWebhook || string(hook.Metadata) != "meta" {
		t.Fatalf("webhook = %#v err=%v", hook, err)
	}

	// A webhook takes any number of requests, and its payloads are opaque to
	// the World.
	for range 2 {
		conformAppend(t, world, runID, worlds.EventTypeHookReceived, "hook_web", conformReceived(t, []byte("devl-request")))
	}
	hook, err = world.HooksGetByToken(ctx, worlds.HooksGetByTokenInput{Token: token})
	if err != nil || hook.HookID != "hook_web" {
		t.Fatalf("webhook after requests = %#v err=%v", hook, err)
	}
	plain := token + "-plain"
	if _, err := world.EventsCreate(ctx, worlds.EventsCreateInput{RunID: runID, Event: conformEvent(t, worlds.EventTypeHookCreated, "hook_plain_web", conformHookData(plain, false, 0))}); err != nil {
		t.Fatal(err)
	}
	if hook, err := world.HooksGetByToken(ctx, worlds.HooksGetByTokenInput{Token: plain}); err != nil || hook.IsWebhook {
		t.Fatalf("plain hook = %#v err=%v", hook, err)
	}
}

func conformHookDisposal(t *testing.T, world worlds.World) {
	ctx := context.Background()
	runID := conformCreateRun(t, world, "hook_disposal")
	other := conformCreateRun(t, world, "hook_disposal_other")
	token := fmt.Sprintf("dispose-%d", time.Now().UnixNano())
	if _, err := conformClaim(world, runID, "hook_a", token, false); err != nil {
		t.Fatal(err)
	}

	_, err := world.EventsCreate(ctx, worlds.EventsCreateInput{RunID: other, Event: conformEvent(t, worlds.EventTypeHookDisposed, "hook_a", nil)})
	conformExpectType[*worlds.HookNotFoundError](t, err, "dispose another run's hook")
	if owner, err := world.HooksGetByToken(ctx, worlds.HooksGetByTokenInput{Token: token}); err != nil || owner.HookID != "hook_a" {
		t.Fatalf("token owner = %#v err=%v", owner, err)
	}
	_, err = world.EventsCreate(ctx, worlds.EventsCreateInput{RunID: runID, Event: conformEvent(t, worlds.EventTypeHookDisposed, "hook_missing", nil)})
	conformExpectType[*worlds.HookNotFoundError](t, err, "dispose a missing hook")
	_, err = world.HooksGet(ctx, worlds.HooksGetInput{HookID: "hook_missing"})
	conformExpectType[*worlds.HookNotFoundError](t, err, "hook after disposing a missing hook")

	conformAppend(t, world, runID, worlds.EventTypeHookDisposed, "hook_a", nil)
	// A disposed hook is gone, so a repeated disposal or a late delivery
	// finds no hook.
	_, err = world.EventsCreate(ctx, worlds.EventsCreateInput{RunID: runID, Event: conformEvent(t, worlds.EventTypeHookDisposed, "hook_a", nil)})
	conformExpectType[*worlds.HookNotFoundError](t, err, "repeated hook_disposed")
	_, err = world.EventsCreate(ctx, worlds.EventsCreateInput{RunID: runID, Event: conformEvent(t, worlds.EventTypeHookReceived, "hook_a", conformReceived(t, []byte("late")))})
	conformExpectType[*worlds.HookNotFoundError](t, err, "resume a disposed hook")

	// A forced claim disposes the hook it took the token from, in its run.
	forced := token + "-forced"
	if _, err := conformClaim(world, runID, "hook_f", forced, false); err != nil {
		t.Fatal(err)
	}
	if _, err := conformClaim(world, other, "hook_g", forced, true); err != nil {
		t.Fatal(err)
	}
	_, err = world.EventsCreate(ctx, worlds.EventsCreateInput{RunID: runID, Event: conformEvent(t, worlds.EventTypeHookDisposed, "hook_f", nil)})
	conformExpectType[*worlds.HookNotFoundError](t, err, "dispose a force-claimed hook")
	_, err = world.HooksGet(ctx, worlds.HooksGetInput{HookID: "hook_f"})
	conformExpectType[*worlds.HookNotFoundError](t, err, "force-claimed hook")
	if owner, err := world.HooksGetByToken(ctx, worlds.HooksGetByTokenInput{Token: forced}); err != nil || owner.HookID != "hook_g" {
		t.Fatalf("force-claimed token owner = %#v err=%v", owner, err)
	}
	_, err = world.EventsCreate(ctx, worlds.EventsCreateInput{RunID: runID, Event: conformEvent(t, worlds.EventTypeHookReceived, "hook_f", conformReceived(t, []byte("late")))})
	conformExpectType[*worlds.HookForceClaimedError](t, err, "resume a force-claimed hook")
	// The refusal names the run and hook that took the token.
	if claimed, _ := errors.AsType[*worlds.HookForceClaimedError](err); claimed.RunID != other || claimed.HookID != "hook_g" {
		t.Fatalf("force-claimed refusal = %#v, want run %s and hook_g", claimed, other)
	}
}

// SDK: packages/world-local/src/storage/atomic-start-hook.test.ts > atomic start Hook (world-local) > writes the start Hook with its run, so it resolves at once
func conformStartHook(t *testing.T, world worlds.World) {
	if !world.Capabilities().AtomicStartHook.On() {
		return
	}
	ctx := context.Background()
	token := fmt.Sprintf("conformance-start-%d", time.Now().UnixNano())
	owner := conformRunID("start_hook")
	if _, err := world.EventsCreateRun(ctx, worlds.EventsCreateRunInput{RunID: owner, WorkflowName: "conformance", StartHook: &worlds.StartHook{Token: token, Metadata: []byte(`"metadata"`)}}); err != nil {
		t.Fatal(err)
	}
	// The start hook exists with the run, under its run's ID.
	hook, err := world.HooksGetByToken(ctx, worlds.HooksGetByTokenInput{Token: token})
	if err != nil || hook.HookID != worlds.StartHookID(owner) || hook.RunID != owner || string(hook.Metadata) != `"metadata"` {
		t.Fatalf("start hook = %+v, %v", hook, err)
	}
	events := conformAllEvents(t, world, owner)
	if start := worlds.RunStartHook(events[0].Data); len(events) != 1 || start == nil || start.Token != token || start.HookID != worlds.StartHookID(owner) {
		t.Fatalf("run_created = %s", events[0].Data)
	}
	// It takes payloads while its run is still pending.
	conformAppend(t, world, owner, worlds.EventTypeHookReceived, string(worlds.StartHookID(owner)), conformReceived(t, "early"))

	// A second start with the token is refused before it becomes a run.
	duplicate := conformRunID("start_hook_duplicate")
	_, err = world.EventsCreateRun(ctx, worlds.EventsCreateRunInput{RunID: duplicate, WorkflowName: "conformance", StartHook: &worlds.StartHook{Token: token}})
	var conflict *worlds.HookConflictError
	if !errors.As(err, &conflict) || conflict.RunID != owner {
		t.Fatalf("duplicate start error = %v", err)
	}
	if _, err := world.RunsGet(ctx, worlds.RunsGetInput{RunID: duplicate}); !errors.Is(err, worlds.ErrRunNotFound) {
		t.Fatalf("refused start created a run: %v", err)
	}

	// The run's end frees the token, unless its retention has not passed.
	conformAppend(t, world, owner, worlds.EventTypeRunCancelled, "", nil)
	retained := conformRunID("start_hook_retained")
	until := time.Now().Add(time.Hour)
	if _, err := world.EventsCreateRun(ctx, worlds.EventsCreateRunInput{RunID: retained, WorkflowName: "conformance", StartHook: &worlds.StartHook{Token: token, TokenRetentionUntil: &until}}); err != nil {
		t.Fatalf("start after the owner ended: %v", err)
	}
	conformAppend(t, world, retained, worlds.EventTypeRunCancelled, "", nil)
	_, err = world.EventsCreateRun(ctx, worlds.EventsCreateRunInput{RunID: conformRunID("start_hook_after_retention"), WorkflowName: "conformance", StartHook: &worlds.StartHook{Token: token}})
	conformExpectType[*worlds.HookConflictError](t, err, "start during the token's retention")
}

// SDK: packages/world-local/src/storage/hook-resume-dedup.test.ts > world-local hook_received resume dedup > collapses the two writers of ONE resume onto a single event
// SDK: packages/world-local/src/storage/hook-resume-dedup.test.ts > world-local hook_received resume dedup > keeps distinct resumes of a reusable hook as separate events
// SDK: packages/world-local/src/storage/hook-resume-dedup.test.ts > world-local hook_received resume dedup > rejects a reused resumeId that carries a different payload
// SDK: packages/world-local/src/storage/hook-resume-dedup.test.ts > world-local hook_received resume dedup > rejects a reused resumeId + digest that belongs to a DIFFERENT hook
//
// conformResumeDedup checks a World that deduplicates resumes: a repeat of a
// resume returns the event it committed and appends nothing, a repeat with
// another payload is refused, and the event records its resume.
func conformResumeDedup(t *testing.T, world worlds.World) {
	ctx := context.Background()
	runID := conformCreateRun(t, world, "resume")
	conformAppend(t, world, runID, worlds.EventTypeHookCreated, "hook_resume", conformHookData("resume:"+string(runID), false, 0))
	if hook, err := world.HooksGetByToken(ctx, worlds.HooksGetByTokenInput{Token: "resume:" + string(runID)}); err != nil {
		t.Fatal(err)
	} else if !world.Capabilities().HookResumeDedup && (hook.ResumeCapabilities == nil || hook.ResumeCapabilities.HookResumeDedupVersion < worlds.HookResumeDedupVersion) {
		t.Skip("the World does not deduplicate resumes")
	}
	resume := func(resumeID, payload string) (worlds.EventResult, error) {
		data, _ := worlds.EncodeHookReceived([]byte(payload), "conformance")
		return world.EventsCreate(ctx, worlds.EventsCreateInput{RunID: runID, Event: worlds.EventsCreateRequest{EventType: worlds.EventTypeHookReceived, CorrelationID: "hook_resume", Data: data}, ResumeID: resumeID, ResumePayloadDigest: worlds.ResumeDigest([]byte(payload))})
	}
	first, err := resume("resume_a", `"one"`)
	if err != nil || first.Allocated != 0 {
		t.Fatalf("resume = %+v err = %v", first, err)
	}
	repeat, err := resume("resume_a", `"one"`)
	if err != nil || repeat.Allocated != 0 || repeat.EventID != first.EventID {
		t.Fatalf("repeated resume = %+v err = %v, want the first resume's event", repeat, err)
	}
	// A resume ID names one resume of one hook: the local World refuses
	// another as a conflict, and the Postgres World as invalid.
	_, err = resume("resume_a", `"two"`)
	conformExpectRefusedResume(t, err, "a resume repeated with another payload")
	conformAppend(t, world, runID, worlds.EventTypeHookCreated, "hook_other", conformHookData("other:"+string(runID), false, 0))
	other, _ := worlds.EncodeHookReceived([]byte(`"one"`), "conformance")
	_, err = world.EventsCreate(ctx, worlds.EventsCreateInput{RunID: runID, Event: worlds.EventsCreateRequest{EventType: worlds.EventTypeHookReceived, CorrelationID: "hook_other", Data: other}, ResumeID: "resume_a", ResumePayloadDigest: worlds.ResumeDigest([]byte(`"one"`))})
	conformExpectRefusedResume(t, err, "a resume repeated for another hook")
	if _, err := resume("resume_b", `"one"`); err != nil {
		t.Fatalf("another resume: %v", err)
	}
	received := 0
	for _, event := range conformAllEvents(t, world, runID) {
		if event.EventType != worlds.EventTypeHookReceived {
			continue
		}
		received++
		if event.EventID == first.EventID && event.ResumeID != "resume_a" {
			t.Fatalf("event %s resume = %q, want resume_a", event.EventID, event.ResumeID)
		}
	}
	if received != 2 {
		t.Fatalf("hook_received events = %d, want 2", received)
	}
}

// SDK: packages/world-local/src/storage/atomic-start-hook.test.ts > atomic start Hook (world-local) > records a refusal, and answers it again once the token is free
//
// conformStartHookDecisions checks that a World's decision on a start hook
// candidate is permanent: a repeat of an accepted candidate returns its run,
// which echoes its start hook, and a rejected one is refused again, naming
// the same run, even once the token is free. A candidate too old to create is
// refused, and the start hook's ID is the start hook's alone.
//
// SDK: packages/world/src/start-hook.test.ts > start Hook schemas > round-trips the echo on a run
func conformStartHookDecisions(t *testing.T, world worlds.World) {
	if !world.Capabilities().AtomicStartHook.On() {
		return
	}
	ctx := context.Background()
	token := fmt.Sprintf("conformance-decision-%d", time.Now().UnixNano())
	owner := worlds.NewRunID()
	created, err := world.EventsCreateRun(ctx, worlds.EventsCreateRunInput{RunID: owner, WorkflowName: "conformance", StartHook: &worlds.StartHook{Token: token, Metadata: []byte(`"metadata"`)}})
	if err != nil {
		t.Fatal(err)
	}
	again, err := world.EventsCreateRun(ctx, worlds.EventsCreateRunInput{RunID: owner, WorkflowName: "conformance", StartHook: &worlds.StartHook{Token: token}})
	if err != nil || again.EventID != created.EventID {
		t.Fatalf("repeated accepted start = %+v err = %v, want its run_created", again, err)
	}
	run, err := world.RunsGet(ctx, worlds.RunsGetInput{RunID: owner})
	if err != nil || run.StartHook == nil || run.StartHook.Token != token || run.StartHook.HookID != worlds.StartHookID(owner) || run.StartHook.Metadata != nil {
		t.Fatalf("run start hook = %+v err = %v, want the echo without metadata", run.StartHook, err)
	}
	// The start hook's ID is not another hook's.
	_, err = world.EventsCreate(ctx, worlds.EventsCreateInput{RunID: owner, Event: conformEvent(t, worlds.EventTypeHookCreated, string(worlds.StartHookID(owner)), conformHookData("other:"+token, false, 0))})
	conformExpect(t, err, worlds.ErrEventInvalid, "a hook_created under the start hook's ID")

	refused := worlds.NewRunID()
	var conflict *worlds.HookConflictError
	if _, err := world.EventsCreateRun(ctx, worlds.EventsCreateRunInput{RunID: refused, WorkflowName: "conformance", StartHook: &worlds.StartHook{Token: token}}); !errors.As(err, &conflict) || conflict.RunID != owner {
		t.Fatalf("conflicting start = %v", err)
	}
	// The owner frees the token, and the refused candidate stays refused.
	conformAppend(t, world, owner, worlds.EventTypeHookDisposed, string(worlds.StartHookID(owner)), nil)
	if _, err := world.EventsCreateRun(ctx, worlds.EventsCreateRunInput{RunID: refused, WorkflowName: "conformance", StartHook: &worlds.StartHook{Token: token}}); !errors.As(err, &conflict) || conflict.RunID != owner {
		t.Fatalf("repeated refused start = %v, want the same conflict", err)
	}
	data, _ := worlds.RunCreatedData(worlds.EventsCreateRunInput{RunID: refused, WorkflowName: "conformance", DeploymentID: "conformance", StartHook: &worlds.StartHook{Token: token}})
	if _, err := world.EventsCreate(ctx, worlds.EventsCreateInput{RunID: refused, Event: worlds.EventsCreateRequest{EventType: worlds.EventTypeRunStarted, Data: data}}); !errors.As(err, &conflict) || conflict.RunID != owner {
		t.Fatalf("refused candidate's run_started = %v, want the same conflict", err)
	}
	if _, err := world.RunsGet(ctx, worlds.RunsGetInput{RunID: refused}); !errors.Is(err, worlds.ErrRunNotFound) {
		t.Fatalf("refused candidate has a run: %v", err)
	}
	// A refused candidate's ID with another token, and an ordinary run's ID
	// with a start hook, are refused for good.
	_, err = world.EventsCreateRun(ctx, worlds.EventsCreateRunInput{RunID: refused, WorkflowName: "conformance", StartHook: &worlds.StartHook{Token: token + "-other"}})
	conformExpect(t, err, worlds.ErrStartHookRejected, "a refused candidate with another token")
	ordinary := conformCreateRun(t, world, "start_hook_ordinary")
	_, err = world.EventsCreateRun(ctx, worlds.EventsCreateRunInput{RunID: ordinary, WorkflowName: "conformance", StartHook: &worlds.StartHook{Token: token + "-ordinary"}})
	conformExpect(t, err, worlds.ErrStartHookRejected, "an ordinary run's ID with a start hook")
	_, err = world.EventsCreateRun(ctx, worlds.EventsCreateRunInput{RunID: owner, WorkflowName: "conformance", StartHook: &worlds.StartHook{Token: token + "-other"}})
	conformExpect(t, err, worlds.ErrStartHookRejected, "an accepted candidate with another token")
	// A candidate older than any start can be is refused.
	old := worlds.RunID("wrun_" + ulid.MustNew(ulid.Timestamp(time.Now().Add(-worlds.StartHookCandidateMaxAge-time.Hour)), rand.Reader).String())
	_, err = world.EventsCreateRun(ctx, worlds.EventsCreateRunInput{RunID: old, WorkflowName: "conformance", StartHook: &worlds.StartHook{Token: token + "-old"}})
	conformExpect(t, err, worlds.ErrStartHookRejected, "a start hook candidate past its age")
}

// conformExpectRefusedResume checks the refusal of a resume ID repeated with
// another hook or payload: ErrEntityConflict, as the local World refuses
// it, or ErrEventInvalid, as the Postgres World does.
func conformExpectRefusedResume(t *testing.T, err error, label string) {
	t.Helper()
	if !errors.Is(err, worlds.ErrEntityConflict) && !errors.Is(err, worlds.ErrEventInvalid) {
		t.Fatalf("%s: error = %v, want %v or %v", label, err, worlds.ErrEntityConflict, worlds.ErrEventInvalid)
	}
}

// sdkRequireResumeDedup skips the test unless the World deduplicates the
// resumes of the hook that holds token.
func sdkRequireResumeDedup(t *testing.T, world worlds.World, token string) {
	t.Helper()
	if world.Capabilities().HookResumeDedup {
		return
	}
	hook, err := world.HooksGetByToken(context.Background(), worlds.HooksGetByTokenInput{Token: token})
	if err != nil {
		t.Fatal(err)
	}
	if hook.ResumeCapabilities == nil || hook.ResumeCapabilities.HookResumeDedupVersion < worlds.HookResumeDedupVersion {
		t.Skip("the World does not deduplicate resumes")
	}
}

// sdkHookID returns a hook ID made of name and the end of runID, so the
// hooks of different runs of one World do not share IDs.
func sdkHookID(name string, runID worlds.RunID) string {
	return name + "_" + string(runID[len(runID)-8:])
}

// sdkConflict checks that result is a hook_conflict over token naming
// holder, and that it created no hook.
func sdkConflict(t *testing.T, result worlds.EventResult, token string, holder worlds.RunID) {
	t.Helper()
	var data protocol.HookConflictData
	if result.EventType != worlds.EventTypeHookConflict || protocol.Unmarshal(result.Data, &data) != nil || data.Token != token || worlds.RunID(data.ConflictingRunID) != holder || result.Hook != nil {
		t.Fatalf("claim = %+v (data %s), want a hook_conflict over %q naming %s", result, result.Data, token, holder)
	}
}

// sdkClaim appends a hook_created of hookID claiming token.
func sdkClaim(t *testing.T, world worlds.World, runID worlds.RunID, hookID, token string, retention time.Duration) worlds.EventResult {
	t.Helper()
	data := protocol.HookCreatedData{Token: token}
	if retention > 0 {
		until := time.Now().Add(retention).UTC().Truncate(time.Millisecond)
		data.TokenRetentionUntil = new(protocol.Timestamp(until.UnixMilli()))
	}
	return conformAppend(t, world, runID, worlds.EventTypeHookCreated, hookID, data)
}

// sdkSameHook checks that got is the hook want, as a read returns it.
func sdkSameHook(t *testing.T, got, want worlds.Hook) {
	t.Helper()
	if got.HookID != want.HookID || got.RunID != want.RunID || got.Token != want.Token || string(got.Metadata) != string(want.Metadata) || got.IsWebhook != want.IsWebhook || !got.CreatedAt.Equal(want.CreatedAt) {
		t.Fatalf("hook = %+v, want %+v", got, want)
	}
}

// SDK: packages/world-local/src/storage.test.ts > Storage > hooks > create > should create a new hook
// SDK: packages/world-local/src/storage.test.ts > Storage > hooks > create > should return hook_conflict event when creating a hook with a duplicate token
// SDK: packages/world-local/src/storage.test.ts > Storage > hooks > create > should allow multiple hooks with different tokens for the same run
// SDK: packages/world-local/src/storage.test.ts > Storage > hooks > create > should allow the same token only after disposing the previous hook
// SDK: packages/world-local/src/storage.test.ts > Storage > hooks > create > should enforce token uniqueness across different runs within the same project
// SDK: packages/world-local/src/storage.test.ts > Storage > hooks > create > should reject concurrent creates for the same token atomically
// SDK: packages/world-local/src/storage.test.ts > Storage > hooks > get > should retrieve an existing hook by hookId
// SDK: packages/world-local/src/storage.test.ts > Storage > hooks > get > should throw error for non-existent hook
// SDK: packages/world-local/src/storage.test.ts > Storage > hooks > get > should respect resolveData option
// SDK: packages/world-local/src/storage.test.ts > Storage > hooks > getByToken > should retrieve an existing hook by token
// SDK: packages/world-local/src/storage.test.ts > Storage > hooks > getByToken > should throw error for non-existent token
// SDK: packages/world-local/src/storage.test.ts > Storage > hooks > getByToken > should find the correct hook when multiple hooks exist
func conformSDKHooks(t *testing.T, world worlds.World) {
	ctx := context.Background()
	newRun := func(t *testing.T) worlds.RunID { return sdkRun(t, world, "test-workflow", []byte(`[]`)) }
	token := func(name string, runID worlds.RunID) string { return name + ":" + string(runID) }
	getByID := func(t *testing.T, hookID worlds.HookID, resolve worlds.ResolveData) worlds.Hook {
		t.Helper()
		hook, err := world.HooksGet(ctx, worlds.HooksGetInput{HookID: hookID, ResolveData: resolve})
		if err != nil {
			t.Fatal(err)
		}
		return hook
	}
	t.Run("create", func(t *testing.T) {
		runID := newRun(t)
		result := sdkClaim(t, world, runID, sdkHookID("hook_123", runID), token("my-hook-token", runID), 0)
		if hook := result.Hook; hook == nil || hook.RunID != runID || hook.HookID != worlds.HookID(sdkHookID("hook_123", runID)) || hook.Token != token("my-hook-token", runID) || hook.CreatedAt.IsZero() {
			t.Fatalf("hook = %+v", result.Hook)
		}
	})
	t.Run("duplicate token", func(t *testing.T) {
		runID := newRun(t)
		shared := token("duplicate-test-token", runID)
		sdkClaim(t, world, runID, sdkHookID("hook_1", runID), shared, 0)
		result := sdkClaim(t, world, runID, sdkHookID("hook_2", runID), shared, 0)
		sdkConflict(t, result, shared, runID)
		if event, err := world.EventsGet(ctx, worlds.EventsGetInput{RunID: runID, EventID: result.EventID}); err != nil || event.CorrelationID != sdkHookID("hook_2", runID) {
			t.Fatalf("hook_conflict = %+v err = %v", event, err)
		}
	})
	t.Run("different tokens", func(t *testing.T) {
		runID := newRun(t)
		first := sdkClaim(t, world, runID, sdkHookID("hook_1", runID), token("token-1", runID), 0)
		second := sdkClaim(t, world, runID, sdkHookID("hook_2", runID), token("token-2", runID), 0)
		if first.Hook == nil || first.Hook.Token != token("token-1", runID) || second.Hook == nil || second.Hook.Token != token("token-2", runID) {
			t.Fatalf("hooks = %+v and %+v", first.Hook, second.Hook)
		}
	})
	t.Run("token after disposal", func(t *testing.T) {
		runID := newRun(t)
		reusable := token("reusable-token", runID)
		sdkClaim(t, world, runID, sdkHookID("hook_1", runID), reusable, time.Minute)
		sdkConflict(t, sdkClaim(t, world, runID, sdkHookID("hook_2", runID), reusable, 0), reusable, runID)
		conformAppend(t, world, runID, worlds.EventTypeHookDisposed, sdkHookID("hook_1", runID), nil)
		if claimed := sdkClaim(t, world, runID, sdkHookID("hook_2", runID), reusable, 0); claimed.Hook == nil || claimed.Hook.Token != reusable || claimed.Hook.HookID != worlds.HookID(sdkHookID("hook_2", runID)) {
			t.Fatalf("claim after disposal = %+v", claimed)
		}
	})
	t.Run("across runs", func(t *testing.T) {
		runID := newRun(t)
		other := sdkRun(t, world, "another-workflow", []byte(`[]`))
		shared := token("shared-token-across-runs", runID)
		sdkClaim(t, world, runID, sdkHookID("hook_1", runID), shared, 0)
		sdkConflict(t, sdkClaim(t, world, other, sdkHookID("hook_2", other), shared, 0), shared, runID)
	})
	t.Run("concurrent creates", func(t *testing.T) {
		runID := newRun(t)
		shared := token("concurrent-token", runID)
		results := make([]worlds.EventResult, 5)
		errs := make([]error, 5)
		var group sync.WaitGroup
		for i := range 5 {
			group.Go(func() {
				results[i], errs[i] = sdkTry(world, runID, worlds.EventTypeHookCreated, fmt.Sprintf("concurrent_hook_%d", i), protocol.HookCreatedData{Token: shared})
			})
		}
		group.Wait()
		if err := errors.Join(errs...); err != nil {
			t.Fatal(err)
		}
		created := 0
		for _, result := range results {
			if result.EventType == worlds.EventTypeHookCreated {
				created++
				continue
			}
			sdkConflict(t, result, shared, runID)
		}
		if created != 1 {
			t.Fatalf("created = %d, want 1", created)
		}
	})
	t.Run("get", func(t *testing.T) {
		runID := newRun(t)
		created := sdkClaim(t, world, runID, sdkHookID("hook_123", runID), token("test-token-123", runID), 0)
		sdkSameHook(t, getByID(t, worlds.HookID(sdkHookID("hook_123", runID)), ""), *created.Hook)
	})
	t.Run("missing hook", func(t *testing.T) {
		_, err := world.HooksGet(ctx, worlds.HooksGetInput{HookID: "nonexistent_hook"})
		conformExpectType[*worlds.HookNotFoundError](t, err, "missing hook")
	})
	t.Run("get without data", func(t *testing.T) {
		runID := newRun(t)
		conformAppend(t, world, runID, worlds.EventTypeHookCreated, sdkHookID("hook_with_response", runID), protocol.HookCreatedData{Token: token("test-token", runID), Metadata: []byte(`"meta"`)})
		created := getByID(t, worlds.HookID(sdkHookID("hook_with_response", runID)), worlds.ResolveDataAll)
		if string(created.Metadata) != `"meta"` {
			t.Fatalf("hook with data = %+v", created)
		}
		if stripped := getByID(t, worlds.HookID(sdkHookID("hook_with_response", runID)), worlds.ResolveDataNone); stripped.Metadata != nil || stripped.HookID != worlds.HookID(sdkHookID("hook_with_response", runID)) {
			t.Fatalf("hook without data = %+v", stripped)
		}
	})
	t.Run("get by token", func(t *testing.T) {
		runID := newRun(t)
		created := sdkClaim(t, world, runID, sdkHookID("hook_123", runID), token("test-token-123", runID), 0)
		hook, err := world.HooksGetByToken(ctx, worlds.HooksGetByTokenInput{Token: token("test-token-123", runID)})
		if err != nil {
			t.Fatal(err)
		}
		sdkSameHook(t, hook, *created.Hook)
	})
	t.Run("missing token", func(t *testing.T) {
		_, err := world.HooksGetByToken(ctx, worlds.HooksGetByTokenInput{Token: "nonexistent-token"})
		conformExpectType[*worlds.HookNotFoundError](t, err, "missing token")
	})
	t.Run("token among several", func(t *testing.T) {
		runID := newRun(t)
		first := sdkClaim(t, world, runID, sdkHookID("hook_1", runID), token("token-1", runID), 0)
		sdkClaim(t, world, runID, sdkHookID("hook_2", runID), token("token-2", runID), 0)
		sdkClaim(t, world, runID, sdkHookID("hook_3", runID), token("token-3", runID), 0)
		hook, err := world.HooksGetByToken(ctx, worlds.HooksGetByTokenInput{Token: token("token-1", runID)})
		if err != nil || hook.HookID != worlds.HookID(sdkHookID("hook_1", runID)) {
			t.Fatalf("hook = %+v err = %v", hook, err)
		}
		sdkSameHook(t, hook, *first.Hook)
	})
}

// SDK: packages/world-local/src/storage.test.ts > Storage > hooks > list > should list all hooks
// SDK: packages/world-local/src/storage.test.ts > Storage > hooks > list > should filter hooks by runId
// SDK: packages/world-local/src/storage.test.ts > Storage > hooks > list > should support pagination
// SDK: packages/world-local/src/storage.test.ts > Storage > hooks > list > should support ascending sort order
// SDK: packages/world-local/src/storage.test.ts > Storage > hooks > list > should respect resolveData option
// SDK: packages/world-local/src/storage.test.ts > Storage > hooks > list > should handle empty result set
//
// Each listing is of one run's hooks, so hooks other cases create do not
// count.
func conformSDKHooksList(t *testing.T, world worlds.World) {
	ctx := context.Background()
	list := func(t *testing.T, input worlds.HooksListInput) worlds.PaginatedResponse[worlds.Hook] {
		t.Helper()
		page, err := world.HooksList(ctx, input)
		if err != nil {
			t.Fatal(err)
		}
		return page
	}
	hookIDs := func(hooks []worlds.Hook) []worlds.HookID {
		ids := make([]worlds.HookID, len(hooks))
		for index, hook := range hooks {
			ids[index] = hook.HookID
		}
		return ids
	}
	two := func(t *testing.T) worlds.RunID {
		runID := sdkRun(t, world, "test-workflow", []byte(`[]`))
		sdkClaim(t, world, runID, sdkHookID("hook_1", runID), "token-1:"+string(runID), 0)
		time.Sleep(2 * time.Millisecond)
		sdkClaim(t, world, runID, sdkHookID("hook_2", runID), "token-2:"+string(runID), 0)
		return runID
	}
	t.Run("oldest first", func(t *testing.T) {
		runID := two(t)
		page := list(t, worlds.HooksListInput{RunID: runID})
		if !slices.Equal(hookIDs(page.Data), []worlds.HookID{worlds.HookID(sdkHookID("hook_1", runID)), worlds.HookID(sdkHookID("hook_2", runID))}) || page.Data[1].CreatedAt.Before(page.Data[0].CreatedAt) {
			t.Fatalf("hooks = %+v", page.Data)
		}
	})
	t.Run("by run", func(t *testing.T) {
		runID := sdkRun(t, world, "test-workflow", []byte(`[]`))
		other := sdkRun(t, world, "test-workflow-2", []byte(`[]`))
		sdkClaim(t, world, runID, sdkHookID("hook_run1", runID), "token-run1:"+string(runID), 0)
		sdkClaim(t, world, other, sdkHookID("hook_run2", other), "token-run2:"+string(other), 0)
		if page := list(t, worlds.HooksListInput{RunID: other}); len(page.Data) != 1 || page.Data[0].HookID != worlds.HookID(sdkHookID("hook_run2", other)) || page.Data[0].RunID != other {
			t.Fatalf("hooks = %+v", page.Data)
		}
	})
	t.Run("pagination", func(t *testing.T) {
		runID := sdkRun(t, world, "test-workflow", []byte(`[]`))
		for i := range 5 {
			sdkClaim(t, world, runID, sdkHookID(fmt.Sprintf("hook_%d", i), runID), fmt.Sprintf("token-%d:%s", i, runID), 0)
		}
		first := list(t, worlds.HooksListInput{RunID: runID, Pagination: worlds.PaginationOptions{Limit: 2}})
		if len(first.Data) != 2 || first.Cursor == "" || !first.HasMore {
			t.Fatalf("first page = %+v", first)
		}
		second := list(t, worlds.HooksListInput{RunID: runID, Pagination: worlds.PaginationOptions{Limit: 2, Cursor: first.Cursor}})
		if len(second.Data) != 2 || second.Data[0].HookID == first.Data[0].HookID {
			t.Fatalf("second page = %+v", second)
		}
	})
	t.Run("ascending", func(t *testing.T) {
		runID := two(t)
		page := list(t, worlds.HooksListInput{RunID: runID, Pagination: worlds.PaginationOptions{SortOrder: worlds.SortOrderAscending}})
		if !slices.Equal(hookIDs(page.Data), []worlds.HookID{worlds.HookID(sdkHookID("hook_1", runID)), worlds.HookID(sdkHookID("hook_2", runID))}) {
			t.Fatalf("hooks = %+v", page.Data)
		}
	})
	t.Run("without data", func(t *testing.T) {
		runID := sdkRun(t, world, "test-workflow", []byte(`[]`))
		conformAppend(t, world, runID, worlds.EventTypeHookCreated, sdkHookID("hook_with_response", runID), protocol.HookCreatedData{Token: "token-with-response:" + string(runID), Metadata: []byte(`"meta"`)})
		if page := list(t, worlds.HooksListInput{RunID: runID, ResolveData: worlds.ResolveDataAll}); len(page.Data) != 1 {
			t.Fatalf("hooks with data = %+v", page.Data)
		}
		if page := list(t, worlds.HooksListInput{RunID: runID, ResolveData: worlds.ResolveDataNone}); len(page.Data) != 1 || page.Data[0].Metadata != nil || page.Data[0].HookID != worlds.HookID(sdkHookID("hook_with_response", runID)) {
			t.Fatalf("hooks without data = %+v", page.Data)
		}
	})
	t.Run("empty", func(t *testing.T) {
		runID := sdkRun(t, world, "test-workflow", []byte(`[]`))
		if page := list(t, worlds.HooksListInput{RunID: runID}); len(page.Data) != 0 || page.Cursor != "" || page.HasMore {
			t.Fatalf("hooks = %+v", page)
		}
	})
}

// SDK: packages/world-local/src/storage.test.ts > Storage > hooks > create > keeps a retained Hook available after %s
// SDK: packages/world-local/src/storage.test.ts > Storage > hooks > create > does not delete expired Hooks while reading
// SDK: packages/world-local/src/storage.test.ts > Storage > hooks > create > releases retention only after both its deadline and run end
func conformSDKHookRetention(t *testing.T, world worlds.World) {
	ctx := context.Background()
	ends := map[worlds.EventType]any{
		worlds.EventTypeRunCompleted: protocol.RunCompletedData{Output: []byte(`[]`)},
		worlds.EventTypeRunFailed:    protocol.RunFailedData{Error: []byte(`[]`)},
		worlds.EventTypeRunCancelled: nil,
	}
	for _, end := range []worlds.EventType{worlds.EventTypeRunCompleted, worlds.EventTypeRunFailed, worlds.EventTypeRunCancelled} {
		t.Run("retained after "+string(end), func(t *testing.T) {
			runID := sdkRun(t, world, "test-workflow", []byte(`[]`))
			until := time.Now().Add(time.Minute).UTC().Truncate(time.Millisecond)
			conformAppend(t, world, runID, worlds.EventTypeHookCreated, sdkHookID("hook_retained", runID), protocol.HookCreatedData{Token: "retained-token:" + string(runID), TokenRetentionUntil: new(protocol.Timestamp(until.UnixMilli()))})
			conformAppend(t, world, runID, worlds.EventTypeRunStarted, "", nil)
			conformAppend(t, world, runID, end, "", ends[end])
			page, err := world.HooksList(ctx, worlds.HooksListInput{RunID: runID})
			if err != nil || len(page.Data) != 1 || page.Data[0].HookID != worlds.HookID(sdkHookID("hook_retained", runID)) || page.Data[0].TokenRetentionUntil == nil || !page.Data[0].TokenRetentionUntil.Equal(until) {
				t.Fatalf("hooks = %+v err = %v", page.Data, err)
			}
		})
	}
	t.Run("expired hooks", func(t *testing.T) {
		runID := sdkRun(t, world, "test-workflow", []byte(`[]`))
		until := time.Now().Add(200 * time.Millisecond).UTC()
		conformAppend(t, world, runID, worlds.EventTypeHookCreated, "hook_expired", protocol.HookCreatedData{Token: "expired-hook:" + string(runID), TokenRetentionUntil: new(protocol.Timestamp(until.UnixMilli()))})
		conformAppend(t, world, runID, worlds.EventTypeRunCompleted, "", ends[worlds.EventTypeRunCompleted])
		time.Sleep(time.Until(until) + 10*time.Millisecond)
		if page, err := world.HooksList(ctx, worlds.HooksListInput{RunID: runID}); err != nil || len(page.Data) != 0 {
			t.Fatalf("hooks past their retention = %+v err = %v", page.Data, err)
		}
	})
	t.Run("deadline and run end", func(t *testing.T) {
		runID := sdkRun(t, world, "test-workflow", []byte(`[]`))
		token := "expired-retention-token:" + string(runID)
		until := time.Now().Add(200 * time.Millisecond).UTC()
		conformAppend(t, world, runID, worlds.EventTypeHookCreated, "hook_owner", protocol.HookCreatedData{Token: token, TokenRetentionUntil: new(protocol.Timestamp(until.UnixMilli()))})
		replacement := sdkRun(t, world, "replacement", []byte(`[]`))
		time.Sleep(time.Until(until) + 10*time.Millisecond)
		sdkConflict(t, sdkClaim(t, world, replacement, "hook_conflict", token, 0), token, runID)
		conformAppend(t, world, runID, worlds.EventTypeRunStarted, "", nil)
		conformAppend(t, world, runID, worlds.EventTypeRunCompleted, "", ends[worlds.EventTypeRunCompleted])
		_, err := world.HooksGetByToken(ctx, worlds.HooksGetByTokenInput{Token: token})
		conformExpectType[*worlds.HookNotFoundError](t, err, "token past its retention after the run ended")
		for _, run := range []worlds.RunID{runID, replacement} {
			if page, err := world.HooksList(ctx, worlds.HooksListInput{RunID: run}); err != nil || len(page.Data) != 0 {
				t.Fatalf("hooks of %s = %+v err = %v", run, page.Data, err)
			}
		}
		if claimed := sdkClaim(t, world, replacement, "hook_replacement", token, 0); claimed.Hook == nil || claimed.Hook.RunID != replacement || claimed.Hook.Token != token {
			t.Fatalf("replacement claim = %+v", claimed)
		}
	})
}

// SDK: packages/world-local/src/storage.test.ts > Storage > concurrent entity-creation races > should reject duplicate correlated workflow attr_set events
// SDK: packages/world-local/src/storage.test.ts > Storage > concurrent entity-creation races > should not claim the attr_set correlation lock when validation fails
// SDK: packages/world-local/src/storage.test.ts > Storage > concurrent entity-creation races > should reject sequential duplicate step_created calls
// SDK: packages/world-local/src/storage.test.ts > Storage > concurrent entity-creation races > should reject duplicate same-hook hook_created with EntityConflictError, not hook_conflict
// SDK: packages/world-local/src/storage.test.ts > Storage > concurrent entity-creation races > should still emit hook_conflict for a different hookId reusing the same token in the same run
// SDK: packages/world-local/src/storage.test.ts > Storage > concurrent entity-creation races > should still emit hook_conflict for the same hookId in a different run reusing the same token
// SDK: packages/world-local/src/storage.test.ts > Storage > concurrent entity-creation races > does not mutate an already-committed hook entity when a duplicate hook_created retry collides
func conformSDKRepeatedCreations(t *testing.T, world worlds.World) {
	ctx := context.Background()
	workflow := protocol.AttributeWriter{Type: worlds.AttributeWriterWorkflow}
	value := func(s string) *string { return &s }
	correlated := func(t *testing.T, runID worlds.RunID, eventType worlds.EventType, correlationID string) int {
		t.Helper()
		count := 0
		for _, event := range conformAllEvents(t, world, runID) {
			if event.EventType == eventType && event.CorrelationID == correlationID {
				count++
			}
		}
		return count
	}
	t.Run("attr_set", func(t *testing.T) {
		if !world.Features().SetAttributes {
			t.Skip("the World does not store attributes")
		}
		runID := sdkStartedRun(t, world)
		running := protocol.AttrSetData{Changes: []protocol.AttributeChange{{Key: "phase", Value: value("running")}}, Writer: workflow}
		conformAppend(t, world, runID, worlds.EventTypeAttrSet, "attr_dup_1", running)
		_, err := sdkTry(world, runID, worlds.EventTypeAttrSet, "attr_dup_1", running)
		conformExpect(t, err, worlds.ErrEntityConflict, "repeated attr_set")
		_, err = sdkTry(world, runID, worlds.EventTypeAttrSet, "attr_dup_1", protocol.AttrSetData{Changes: []protocol.AttributeChange{{Key: "phase", Value: value("DIVERGED")}}, Writer: workflow})
		conformExpect(t, err, worlds.ErrEntityConflict, "repeated attr_set with other changes")
		if run, err := world.RunsGet(ctx, worlds.RunsGetInput{RunID: runID}); err != nil || run.Attributes["phase"] != "running" {
			t.Fatalf("attributes = %v err = %v", run.Attributes, err)
		}
		if count := correlated(t, runID, worlds.EventTypeAttrSet, "attr_dup_1"); count != 1 {
			t.Fatalf("attr_set events = %d, want 1", count)
		}
	})
	t.Run("attr_set refused by validation", func(t *testing.T) {
		if !world.Features().SetAttributes {
			t.Skip("the World does not store attributes")
		}
		runID := sdkStartedRun(t, world)
		_, err := sdkTry(world, runID, worlds.EventTypeAttrSet, "attr_validation_retry", protocol.AttrSetData{Changes: []protocol.AttributeChange{{Key: "$reserved", Value: value("nope")}}, Writer: workflow})
		conformExpect(t, err, worlds.ErrAttributeInvalid, "a reserved attribute without the opt-in")
		conformAppend(t, world, runID, worlds.EventTypeAttrSet, "attr_validation_retry", protocol.AttrSetData{Changes: []protocol.AttributeChange{{Key: "$reserved", Value: value("ok")}}, Writer: workflow, AllowReservedAttributes: true})
		if run, err := world.RunsGet(ctx, worlds.RunsGetInput{RunID: runID}); err != nil || run.Attributes["$reserved"] != "ok" {
			t.Fatalf("attributes = %v err = %v", run.Attributes, err)
		}
	})
	t.Run("step_created twice", func(t *testing.T) {
		runID := sdkStartedRun(t, world)
		sdkStep(t, world, runID, "step_seq_dup", "test-step", []byte(`[]`))
		_, err := sdkTry(world, runID, worlds.EventTypeStepCreated, "step_seq_dup", protocol.StepCreatedData{StepName: "test-step", Input: []byte(`[]`)})
		conformExpect(t, err, worlds.ErrEntityConflict, "repeated step_created")
	})
	t.Run("same hook twice", func(t *testing.T) {
		runID := sdkStartedRun(t, world)
		token := "idempotent-token:" + string(runID)
		sdkClaim(t, world, runID, "hook_idem_1", token, 0)
		_, err := sdkTry(world, runID, worlds.EventTypeHookCreated, "hook_idem_1", protocol.HookCreatedData{Token: token})
		conformExpect(t, err, worlds.ErrEntityConflict, "repeated hook_created")
		if created, conflicts := correlated(t, runID, worlds.EventTypeHookCreated, "hook_idem_1"), sdkCount(t, world, runID, worlds.EventTypeHookConflict); created != 1 || conflicts != 0 {
			t.Fatalf("hook_created events = %d, hook_conflict events = %d", created, conflicts)
		}
	})
	t.Run("another hook of the run", func(t *testing.T) {
		runID := sdkStartedRun(t, world)
		token := "same-run-different-hook-token:" + string(runID)
		sdkClaim(t, world, runID, "hook_a", token, 0)
		sdkConflict(t, sdkClaim(t, world, runID, "hook_b", token, 0), token, runID)
	})
	t.Run("the same hook ID in another run", func(t *testing.T) {
		runID := sdkStartedRun(t, world)
		token := "cross-run-same-hookid-token:" + string(runID)
		sdkClaim(t, world, runID, "hook_shared_id", token, 0)
		other := sdkRun(t, world, "other-workflow", []byte(`[]`))
		sdkConflict(t, sdkClaim(t, world, other, "hook_shared_id", token, 0), token, runID)
	})
	t.Run("a repeat with other data", func(t *testing.T) {
		runID := sdkStartedRun(t, world)
		token := "no-mutate-on-duplicate-token:" + string(runID)
		first := conformAppend(t, world, runID, worlds.EventTypeHookCreated, "hook_no_mutate_on_duplicate", protocol.HookCreatedData{Token: token, Metadata: []byte(`[170]`), IsWebhook: true})
		if first.EventType != worlds.EventTypeHookCreated || first.Hook == nil {
			t.Fatalf("hook_created = %+v", first)
		}
		if hook, err := world.HooksGet(ctx, worlds.HooksGetInput{HookID: "hook_no_mutate_on_duplicate"}); err != nil || string(hook.Metadata) != `[170]` || !hook.IsWebhook {
			t.Fatalf("hook = %+v err = %v", hook, err)
		}
		_, err := sdkTry(world, runID, worlds.EventTypeHookCreated, "hook_no_mutate_on_duplicate", protocol.HookCreatedData{Token: token, Metadata: []byte(`[187]`), IsWebhook: false})
		conformExpect(t, err, worlds.ErrEntityConflict, "repeated hook_created with other data")
		if hook, err := world.HooksGet(ctx, worlds.HooksGetInput{HookID: "hook_no_mutate_on_duplicate"}); err != nil || string(hook.Metadata) != `[170]` || !hook.IsWebhook {
			t.Fatalf("hook = %+v err = %v", hook, err)
		}
		if count := correlated(t, runID, worlds.EventTypeHookCreated, "hook_no_mutate_on_duplicate"); count != 1 {
			t.Fatalf("hook_created events = %d, want 1", count)
		}
	})
}

// SDK: packages/world-local/src/storage/hook-force-claim.test.ts > local World hook force-claim > three claimers forcing the same token at once converge on one owner, each loser told
func conformSDKForceClaimRace(t *testing.T, world worlds.World) {
	ctx := context.Background()
	victim := sdkStartedRun(t, world)
	token := "channel:race:" + string(victim)
	sdkClaim(t, world, victim, "hook_victim", token, 0)
	claimers := make([]worlds.RunID, 3)
	for index := range claimers {
		claimers[index] = sdkStartedRun(t, world)
	}
	results := make([]worlds.EventResult, len(claimers))
	errs := make([]error, len(claimers))
	var group sync.WaitGroup
	for index, runID := range claimers {
		group.Go(func() {
			results[index], errs[index] = sdkTry(world, runID, worlds.EventTypeHookCreated, fmt.Sprintf("hook_claimer_%d", index+1), protocol.HookCreatedData{Token: token, Force: true})
		})
	}
	group.Wait()
	if err := errors.Join(errs...); err != nil {
		t.Fatal(err)
	}
	for _, result := range results {
		if result.EventType != worlds.EventTypeHookCreated {
			t.Fatalf("forced claim = %+v", result)
		}
	}
	owner, err := world.HooksGetByToken(ctx, worlds.HooksGetByTokenInput{Token: token})
	if err != nil || !slices.Contains(claimers, owner.RunID) || owner.ClaimedFrom == nil {
		t.Fatalf("owner = %+v err = %v", owner, err)
	}
	var disposal *worlds.Event
	for _, event := range conformAllEvents(t, world, victim) {
		if event.EventType == worlds.EventTypeHookDisposed {
			disposal = &event
		}
	}
	var disposed protocol.HookDisposedData
	if disposal == nil || protocol.Unmarshal(disposal.Data, &disposed) != nil || disposed.ForceClaimedBy == nil || !slices.Contains(claimers, worlds.RunID(disposed.ForceClaimedBy.RunID)) {
		t.Fatalf("victim's disposal = %+v", disposal)
	}
	for _, runID := range claimers {
		want := []worlds.EventType{worlds.EventTypeRunCreated, worlds.EventTypeRunStarted, worlds.EventTypeHookCreated, worlds.EventTypeHookDisposed}
		if runID == owner.RunID {
			want = want[:3]
		}
		if types := sdkTypes(conformAllEvents(t, world, runID)); !slices.Equal(types, want) {
			t.Fatalf("claimer %s events = %v, want %v", runID, types, want)
		}
	}
}

// SDK: packages/world-local/src/storage/hook-resume-dedup.test.ts > world-local hook_received resume dedup > converges a committed resume re-ensured AFTER the hook was disposed
// SDK: packages/world-local/src/storage/hook-resume-producer-consumer.test.ts > world-local lazy hook resume: producer/consumer convergence > producer-wins: the direct write commits first; the consumer re-ensure adopts it
// SDK: packages/world-local/src/storage/hook-resume-producer-consumer.test.ts > world-local lazy hook resume: producer/consumer convergence > consumer-wins: the re-ensure commits first (producer write lost/delayed), then converges on redelivery
// SDK: packages/world-local/src/storage/hook-resume-producer-consumer.test.ts > world-local lazy hook resume: producer/consumer convergence > concurrent race: producer and consumer fire simultaneously and still commit exactly one event
// SDK: packages/world-local/src/storage/hook-resume-producer-consumer.test.ts > world-local lazy hook resume: producer/consumer convergence > distinct resumes of a reusable hook each commit their own event under load
// SDK: packages/world-local/src/storage/hook-resume-producer-consumer.test.ts > world-local lazy hook resume: producer/consumer convergence > terminal rejection: a resume against an already-completed run is rejected and writes no event
func conformSDKResumeConvergence(t *testing.T, world worlds.World) {
	ctx := context.Background()
	setup := func(t *testing.T) worlds.RunID {
		t.Helper()
		runID := sdkRun(t, world, "test-workflow", []byte(`[]`))
		token := "order:1:" + string(runID)
		sdkClaim(t, world, runID, sdkHookID("hook_1", runID), token, 0)
		sdkRequireResumeDedup(t, world, token)
		return runID
	}
	write := func(runID worlds.RunID, resumeID string, payload []byte) (worlds.EventResult, error) {
		data, err := worlds.EncodeHookReceived(payload, "test-workflow")
		if err != nil {
			return worlds.EventResult{}, err
		}
		return world.EventsCreate(ctx, worlds.EventsCreateInput{RunID: runID, Event: worlds.EventsCreateRequest{EventType: worlds.EventTypeHookReceived, CorrelationID: sdkHookID("hook_1", runID), Data: data}, ResumeID: resumeID, ResumePayloadDigest: worlds.ResumeDigest(payload)})
	}
	must := func(t *testing.T, runID worlds.RunID, resumeID string, payload []byte) worlds.EventResult {
		t.Helper()
		result, err := write(runID, resumeID, payload)
		if err != nil {
			t.Fatal(err)
		}
		return result
	}
	received := func(t *testing.T, runID worlds.RunID, want int) {
		t.Helper()
		if count := sdkCount(t, world, runID, worlds.EventTypeHookReceived); count != want {
			t.Fatalf("hook_received events = %d, want %d", count, want)
		}
	}
	t.Run("after the hook was disposed", func(t *testing.T) {
		runID := setup(t)
		payload := []byte(`[1,2,3]`)
		first := must(t, runID, "resume_1", payload)
		conformAppend(t, world, runID, worlds.EventTypeHookDisposed, sdkHookID("hook_1", runID), nil)
		if second := must(t, runID, "resume_1", payload); second.EventID != first.EventID {
			t.Fatalf("resume after disposal = %s, want %s", second.EventID, first.EventID)
		}
		received(t, runID, 1)
		if _, err := write(runID, "resume_2", []byte(`[9]`)); err == nil {
			t.Fatal("a new resume of a disposed hook was accepted")
		}
	})
	t.Run("producer first", func(t *testing.T) {
		runID := setup(t)
		payload := []byte(`[1,2,3]`)
		producer := must(t, runID, "r_1", payload)
		if consumer := must(t, runID, "r_1", payload); consumer.EventID != producer.EventID {
			t.Fatalf("consumer = %s, want %s", consumer.EventID, producer.EventID)
		}
		received(t, runID, 1)
	})
	t.Run("consumer first", func(t *testing.T) {
		runID := setup(t)
		payload := []byte(`[4,5,6]`)
		consumer := must(t, runID, "r_2", payload)
		redelivery := must(t, runID, "r_2", payload)
		lateProducer := must(t, runID, "r_2", payload)
		if redelivery.EventID != consumer.EventID || lateProducer.EventID != consumer.EventID {
			t.Fatalf("redelivery %s and late producer %s, want %s", redelivery.EventID, lateProducer.EventID, consumer.EventID)
		}
		received(t, runID, 1)
	})
	t.Run("concurrent", func(t *testing.T) {
		runID := setup(t)
		payload := []byte(`[7,8,9]`)
		results := make([]worlds.EventResult, 2)
		errs := make([]error, 2)
		var group sync.WaitGroup
		for index := range 2 {
			group.Go(func() { results[index], errs[index] = write(runID, "r_3", payload) })
		}
		group.Wait()
		if err := errors.Join(errs...); err != nil || results[0].EventID != results[1].EventID {
			t.Fatalf("concurrent writes = %s and %s err = %v", results[0].EventID, results[1].EventID, err)
		}
		received(t, runID, 1)
	})
	t.Run("distinct resumes", func(t *testing.T) {
		runID := setup(t)
		const resumes = 5
		results := make([]worlds.EventResult, resumes*2)
		errs := make([]error, resumes*2)
		var group sync.WaitGroup
		for index := range resumes * 2 {
			group.Go(func() {
				resume := index / 2
				results[index], errs[index] = write(runID, fmt.Sprintf("r_multi_%d", resume), fmt.Appendf(nil, "[%d]", resume))
			})
		}
		group.Wait()
		if err := errors.Join(errs...); err != nil {
			t.Fatal(err)
		}
		unique := map[worlds.EventID]bool{}
		for index := 0; index < len(results); index += 2 {
			if results[index].EventID != results[index+1].EventID {
				t.Fatalf("writers of resume %d = %s and %s", index/2, results[index].EventID, results[index+1].EventID)
			}
			unique[results[index].EventID] = true
		}
		if len(unique) != resumes {
			t.Fatalf("events = %d, want %d", len(unique), resumes)
		}
		received(t, runID, resumes)
	})
	t.Run("finished run", func(t *testing.T) {
		runID := setup(t)
		conformAppend(t, world, runID, worlds.EventTypeRunCompleted, "", protocol.RunCompletedData{Output: []byte(`[]`)})
		_, err := write(runID, "r_term", []byte(`[1]`))
		if !is[*worlds.HookNotFoundError](err) && !is[*worlds.RunExpiredError](err) {
			t.Fatalf("resume of a finished run = %v, want HookNotFoundError or RunExpiredError", err)
		}
		received(t, runID, 0)
	})
}

// SDK: packages/world-local/src/storage/atomic-start-hook.test.ts > atomic start Hook (world-local) > refuses a queued candidate older than the orphan bound with a permanent code
// SDK: packages/world-local/src/storage/atomic-start-hook.test.ts > atomic start Hook (world-local) > refuses a candidate that already exists without the start Hook
func conformSDKStartHookCandidates(t *testing.T, world worlds.World) {
	if !world.Capabilities().AtomicStartHook.On() {
		t.Skip("the World creates no start hooks")
	}
	ctx := context.Background()
	creation := func(t *testing.T, runID worlds.RunID, token string) []byte {
		t.Helper()
		data, err := worlds.RunCreatedData(worlds.EventsCreateRunInput{RunID: runID, WorkflowName: "wf", DeploymentID: "dpl_local", Input: []byte(`[1]`), StartHook: &worlds.StartHook{Token: token}})
		if err != nil {
			t.Fatal(err)
		}
		return data
	}
	t.Run("a queued candidate past the orphan bound", func(t *testing.T) {
		dayAgo := worlds.RunID("wrun_" + ulid.MustNew(ulid.Timestamp(time.Now().Add(-25*time.Hour)), rand.Reader).String())
		_, err := world.EventsCreate(ctx, worlds.EventsCreateInput{RunID: dayAgo, Event: worlds.EventsCreateRequest{EventType: worlds.EventTypeRunStarted, Data: creation(t, dayAgo, "order:stale:"+string(dayAgo))}})
		conformExpect(t, err, worlds.ErrStartHookRejected, "a queued candidate minted 25 hours ago")
	})
	t.Run("an ordinary run", func(t *testing.T) {
		runID := worlds.NewRunID()
		if _, err := world.EventsCreateRun(ctx, worlds.EventsCreateRunInput{RunID: runID, WorkflowName: "wf", DeploymentID: "dpl_local", Input: []byte(`[1]`)}); err != nil {
			t.Fatal(err)
		}
		token := "order:x:" + string(runID)
		// The run exists, so its run_started starts it as any run's does.
		if _, err := world.EventsCreate(ctx, worlds.EventsCreateInput{RunID: runID, Event: worlds.EventsCreateRequest{EventType: worlds.EventTypeRunStarted, Data: creation(t, runID, token)}}); err != nil {
			t.Fatalf("run_started of an ordinary run carrying a start hook = %v", err)
		}
		_, err := world.EventsCreateRun(ctx, worlds.EventsCreateRunInput{RunID: runID, WorkflowName: "wf", DeploymentID: "dpl_local", Input: []byte(`[1]`), StartHook: &worlds.StartHook{Token: token}})
		conformExpect(t, err, worlds.ErrStartHookRejected, "a start hook for an ordinary run")
	})
}

// conformSDKStartHook checks what a run's start hook needs and keeps: a
// non-empty token, its token's retention on the run's run_created, and its
// creation by a first delivery's run_started.
//
// SDK: packages/world/src/start-hook.test.ts > start Hook schemas > requires a non-empty string token
// SDK: packages/world/src/start-hook.test.ts > start Hook schemas > parses the start Hook on run_created, with an absolute retention
// SDK: packages/world/src/start-hook.test.ts > start Hook schemas > parses the start Hook on a resilient run_started
func conformSDKStartHook(t *testing.T, world worlds.World) {
	if !world.Capabilities().AtomicStartHook.On() {
		t.Skip("the World does not create start hooks")
	}
	ctx := context.Background()
	t.Run("empty token", func(t *testing.T) {
		runID := conformRunID("sdk_start_empty")
		_, err := world.EventsCreateRun(ctx, worlds.EventsCreateRunInput{RunID: runID, WorkflowName: "conformance", StartHook: &worlds.StartHook{Token: ""}})
		conformExpect(t, err, worlds.ErrEventInvalid, "start hook without a token")
		if _, err := world.RunsGet(ctx, worlds.RunsGetInput{RunID: runID}); !errors.Is(err, worlds.ErrRunNotFound) {
			t.Fatalf("refused start created a run: %v", err)
		}
	})
	t.Run("retention on run_created", func(t *testing.T) {
		runID := conformRunID("sdk_start_retention")
		token := fmt.Sprintf("order:%s", runID)
		until := time.Now().Add(time.Hour).UTC().Truncate(time.Millisecond)
		if _, err := world.EventsCreateRun(ctx, worlds.EventsCreateRunInput{RunID: runID, WorkflowName: "conformance", StartHook: &worlds.StartHook{Token: token, TokenRetentionUntil: &until}}); err != nil {
			t.Fatal(err)
		}
		events := conformAllEvents(t, world, runID)
		start := worlds.RunStartHook(events[0].Data)
		if events[0].EventType != worlds.EventTypeRunCreated || start == nil || start.Token != token || start.TokenRetentionUntil == nil || !start.TokenRetentionUntil.Equal(until) {
			t.Fatalf("run_created start hook = %+v, want token %s retained until %s", start, token, until)
		}
	})
	t.Run("resilient run_started", func(t *testing.T) {
		runID := conformRunID("sdk_start_resilient")
		token := fmt.Sprintf("order:%s", runID)
		data, err := worlds.RunCreatedData(worlds.EventsCreateRunInput{RunID: runID, WorkflowName: "conformance", DeploymentID: "conformance", Input: []byte(`"input"`), StartHook: &worlds.StartHook{Token: token}})
		if err != nil {
			t.Fatal(err)
		}
		one := 1
		if _, err := world.EventsCreate(ctx, worlds.EventsCreateInput{RunID: runID, Event: worlds.EventsCreateRequest{EventType: worlds.EventTypeRunStarted, Data: data}, InBand: true, ExpectedSeqInBand: new(one)}); err != nil {
			t.Fatal(err)
		}
		hook, err := world.HooksGetByToken(ctx, worlds.HooksGetByTokenInput{Token: token})
		if err != nil || hook.RunID != runID || hook.HookID != worlds.StartHookID(runID) {
			t.Fatalf("start hook = %+v err = %v", hook, err)
		}
		if start := worlds.RunStartHook(conformAllEvents(t, world, runID)[0].Data); start == nil || start.Token != token {
			t.Fatalf("run_created start hook = %+v", start)
		}
	})
}
