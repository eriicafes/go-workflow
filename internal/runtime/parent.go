package runtime

import (
	"context"
	"errors"
	"log/slog"
	"time"

	"github.com/eriicafes/go-workflow/worlds"
	"github.com/eriicafes/workflow-sdk-native/go/protocol"
)

// notifyRetryDelays are the waits before each retry of a parent notice, as
// the Workflow SDK's notifyParentOfRunCompletion spaces them.
var notifyRetryDelays = []time.Duration{250 * time.Millisecond, time.Second, 3 * time.Second, 6 * time.Second}

// notifyParent resumes the child-run completion hook of the run that started
// the run this delivery ended. A conflict or retryable failure is tried again,
// and any other failure is logged rather than failing the delivery.
func (r *Runtime) notifyParent(ctx context.Context, notice protocol.ParentNotice) {
	resumeID := worlds.NewResumeID()
	for attempt := 0; ; attempt++ {
		err := r.resumeParent(ctx, notice, resumeID)
		var notFound *worlds.HookNotFoundError
		var expired *worlds.RunExpiredError
		if err == nil || errors.As(err, &notFound) || errors.As(err, &expired) {
			return
		}
		retryable := errors.Is(err, worlds.ErrEntityConflict) || worlds.IsRetryableWorldError(err)
		if attempt >= len(notifyRetryDelays) || !retryable {
			slog.ErrorContext(ctx, "Failed to resume the parent workflow's child-run completion hook",
				"parentRunId", notice.ParentRunID, "error", err)
			return
		}
		select {
		case <-ctx.Done():
			return
		case <-time.After(notifyRetryDelays[attempt]):
		}
	}
}

// resumeParent resumes the parent's hook with the notice's payload.
func (r *Runtime) resumeParent(ctx context.Context, notice protocol.ParentNotice, resumeID string) error {
	hook, err := r.world.HooksGetByToken(ctx, worlds.HooksGetByTokenParams{Token: notice.Token})
	if err != nil {
		return err
	}
	options, err := worlds.HookPayloadOptions(ctx, worlds.NewClient(r.world), hook)
	if err != nil {
		return err
	}
	payload, err := worlds.EncodeDevaluePayload(notice.Payload, options)
	if err != nil {
		return err
	}
	_, err = worlds.ResumeHook(ctx, r.world, hook, payload, resumeID)
	return err
}
