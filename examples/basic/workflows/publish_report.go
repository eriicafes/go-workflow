package workflows

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/eriicafes/go-workflow"
	"github.com/eriicafes/go-workflow/worlds"
)

const (
	// reviewWindow is how long each review round waits for a reviewer.
	reviewWindow = 5 * time.Minute
	// maxRevisions bounds the change requests before publishing is abandoned.
	maxRevisions = 3
)

// publishReport drafts a report while streaming it to reviewers, then waits on
// its review hook. Each change request revises and streams the draft again and
// starts a new review round. An approval publishes it.
//
//use:workflow
func publishReport(ctx context.Context, input PublishReport) (_ PublishReportResult, err error) {
	// Close the draft stream if the run fails, so readers reach its end.
	defer func() {
		if err != nil {
			workflow.Step(ctx, abandonDraft, "publishing abandoned")
		}
	}()

	draft, err := workflow.Step(ctx, writeDraft, input.Topic)
	if err != nil {
		return PublishReportResult{}, err
	}

	reviews := workflow.CreateHook[Review](ctx, workflow.HookOptions{
		Token: ReviewToken(workflow.GetWorkflowMetadata(ctx).RunID),
	})
	defer reviews.Dispose(ctx)
	// Register the hook before the stream invites reviews.
	owner, err := reviews.GetConflict(ctx)
	if err != nil {
		return PublishReportResult{}, err
	}
	if owner != nil {
		return PublishReportResult{}, workflow.FatalError(&workflow.HookConflictError{Token: reviews.Token(), RunID: worlds.RunID(owner.ID())})
	}

	var history []Review
	for {
		if _, err := workflow.Step(ctx, announce, "awaiting review"); err != nil {
			return PublishReportResult{}, err
		}
		deadline := workflow.Timer(ctx, reviewWindow)
		winner, err := workflow.Select(ctx, reviews, deadline)
		if err != nil {
			return PublishReportResult{}, err
		}
		if winner == deadline {
			return PublishReportResult{}, workflow.FatalError(fmt.Errorf("no review within %s", reviewWindow))
		}
		review, err := reviews.Next(ctx)
		if err != nil {
			return PublishReportResult{}, err
		}
		history = append(history, review)
		if _, err := workflow.Step(ctx, announce, describeReview(review)); err != nil {
			return PublishReportResult{}, err
		}
		if review.Approved {
			break
		}
		if len(history) > maxRevisions {
			return PublishReportResult{}, workflow.FatalError(errors.New("too many change requests"))
		}

		draft, err = workflow.Step(ctx, reviseDraft, revision{Draft: draft, Review: review})
		if err != nil {
			return PublishReportResult{}, err
		}
	}

	location, err := workflow.Step(ctx, publishDraft, draft)
	if err != nil {
		return PublishReportResult{}, err
	}
	return PublishReportResult{Draft: draft, Location: location, Reviews: history}, nil
}

// writeDraft writes the draft a paragraph at a time, streaming each one as it
// is written so reviewers can start reading early.
//
//use:step
func writeDraft(ctx context.Context, topic string) (string, error) {
	paragraphs := []string{
		fmt.Sprintf("# %s", topic),
		fmt.Sprintf("Why %s matters, and who it is for.", topic),
		fmt.Sprintf("How teams adopt %s today, with two short case studies.", topic),
		fmt.Sprintf("Open questions about %s and what to watch next.", topic),
	}
	return streamParagraphs(ctx, paragraphs)
}

type revision struct {
	Draft  string
	Review Review
}

// reviseDraft applies a change request and streams the revised draft.
//
//use:step
func reviseDraft(ctx context.Context, input revision) (string, error) {
	paragraphs := append(strings.Split(input.Draft, "\n\n"), "Revision: "+input.Review.Comment)
	return streamParagraphs(ctx, paragraphs)
}

func describeReview(review Review) string {
	reviewer := cmp.Or(review.Reviewer, "reviewer")
	if review.Approved {
		return reviewer + " approved"
	}
	return fmt.Sprintf("%s requested changes: %s", reviewer, review.Comment)
}

// streamParagraphs writes paragraphs to the progress stream one at a time and
// returns them joined as a draft.
func streamParagraphs(ctx context.Context, paragraphs []string) (string, error) {
	writer, err := workflow.Writer(ctx, workflow.WriterOptions{Name: ProgressStream})
	if err != nil {
		return "", err
	}
	defer writer.Close()
	for _, paragraph := range paragraphs {
		if err := typeOut(ctx, 150*time.Millisecond); err != nil {
			return "", err
		}
		if _, err := fmt.Fprintln(writer, paragraph); err != nil {
			return "", err
		}
	}
	return strings.Join(paragraphs, "\n\n"), nil
}

// announce writes a status line to the progress stream.
//
//use:step
func announce(ctx context.Context, line string) (struct{}, error) {
	writer, err := workflow.Writer(ctx, workflow.WriterOptions{Name: ProgressStream})
	if err != nil {
		return struct{}{}, err
	}
	defer writer.Close()
	_, err = fmt.Fprintln(writer, line)
	return struct{}{}, err
}

// publishDraft stores the approved draft and closes the progress stream.
//
//use:step
func publishDraft(ctx context.Context, draft string) (string, error) {
	if err := typeOut(ctx, 200*time.Millisecond); err != nil {
		return "", err
	}
	location := "reports/" + workflow.StepID(ctx) + ".md"

	writer, err := workflow.Writer(ctx, workflow.WriterOptions{Name: ProgressStream})
	if err != nil {
		return "", err
	}
	defer writer.Close()
	if _, err := fmt.Fprintln(writer, "published to "+location); err != nil {
		return "", err
	}
	return location, writer.CloseStream()
}

// abandonDraft is the compensation that ends the progress stream of a run
// that failed.
//
//use:step
func abandonDraft(ctx context.Context, line string) (struct{}, error) {
	writer, err := workflow.Writer(ctx, workflow.WriterOptions{Name: ProgressStream})
	if err != nil {
		return struct{}{}, err
	}
	defer writer.Close()
	if _, err := fmt.Fprintln(writer, line); err != nil {
		return struct{}{}, err
	}
	return struct{}{}, writer.CloseStream()
}

// typeOut stands in for the time it takes to write or store a draft.
func typeOut(ctx context.Context, duration time.Duration) error {
	timer := time.NewTimer(duration)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}
