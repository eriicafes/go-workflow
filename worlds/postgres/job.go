package postgresworld

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/eriicafes/go-workflow/worlds"
	"github.com/eriicafes/go-workflow/worlds/postgres/internal/graphile"
)

const (
	// maxJobAttempts is the most deliveries of one job: the delivery on
	// which the core fails a step with MAX_DELIVERIES_EXCEEDED, the 49th,
	// plus 24 retries of its terminal write.
	maxJobAttempts = 49 + 24
	// handoffPriority puts a handoff's job ahead of the others, whose
	// priority is 0.
	handoffPriority = -1
)

// messageData is a job's payload, the Workflow SDK's MessageData.
type messageData struct {
	// Attempt is the message's attempt when the job was added.
	Attempt int `json:"attempt"`
	// AttemptOffset is the attempts of the jobs before this one, which its
	// own are counted on from.
	AttemptOffset int `json:"attemptOffset,omitempty"`
	// DeliveryOffset is the deliveries of the jobs before this one.
	DeliveryOffset int       `json:"deliveryOffset,omitempty"`
	MessageID      string    `json:"messageId"`
	CreatedAt      time.Time `json:"createdAt"`
	IdempotencyKey string    `json:"idempotencyKey,omitempty"`
	// JobKey is the job key the message was queued under in place of its
	// idempotency key or ID.
	JobKey string `json:"jobKey,omitempty"`
	// ID is the queue's name after Prefix.
	ID     string `json:"id"`
	Prefix string `json:"prefix,omitempty"`
	// DeploymentID is the deployment the message was addressed to, which the
	// executor of a World with Config.DeploymentAffinity delivers it to. The
	// Workflow SDK has no such field.
	DeploymentID string `json:"deploymentId,omitempty"`
	// Data is the message as the flow route receives it, JSON in base64.
	Data string `json:"data"`
}

// key is the job key of the message's jobs.
func (d messageData) key() string {
	switch {
	case d.JobKey != "":
		return d.JobKey
	case d.IdempotencyKey != "":
		return d.IdempotencyKey
	default:
		return d.MessageID
	}
}

func (d messageData) message() (worlds.QueuePayload, error) {
	var message worlds.QueuePayload
	data, err := base64.StdEncoding.DecodeString(d.Data)
	if err != nil {
		return message, err
	}
	return message, json.Unmarshal(data, &message)
}

// newJob is a job to add.
type newJob struct {
	task        string
	data        messageData
	delay       time.Duration
	mode        graphile.Mode
	priority    int
	maxAttempts int
}

// addJob adds job and returns its ID and the ID of the message it holds,
// which is another's when graphile.UnsafeDedupe found one.
func (w *World) addJob(ctx context.Context, db graphile.Querier, job newJob) (id int64, messageID string, err error) {
	payload, err := json.Marshal(job.data)
	if err != nil {
		return 0, "", err
	}
	id, held, err := w.jobs.Add(ctx, db, graphile.NewJob{
		Task:        job.task,
		Key:         job.data.key(),
		Payload:     payload,
		Delay:       job.delay,
		Mode:        job.mode,
		Priority:    job.priority,
		MaxAttempts: job.maxAttempts,
	})
	if err != nil {
		return 0, "", fmt.Errorf("workflow/postgres: queue: %w", err)
	}
	var data messageData
	if err := json.Unmarshal(held, &data); err != nil {
		return 0, "", fmt.Errorf("workflow/postgres: read the queued message: %w", err)
	}
	return id, data.MessageID, nil
}

// claimedJob is a job the World delivers.
type claimedJob struct {
	graphile.Job
	data messageData
}

// attempt and deliveryCount are QueueMeta's of the job's current delivery.
func (j claimedJob) attempt() int       { return j.Attempts + j.data.AttemptOffset }
func (j claimedJob) deliveryCount() int { return j.Attempts + j.data.DeliveryOffset }

// continued returns the job's message for a job that takes this delivery
// over without having delivered it: the job reports this delivery's counts.
func (j claimedJob) continued() messageData {
	data := j.data
	data.Attempt, data.AttemptOffset, data.DeliveryOffset = j.attempt(), j.attempt()-1, j.deliveryCount()-1
	return data
}

// remainingAttempts is how many attempts the job has left, this one
// included.
func (j claimedJob) remainingAttempts() int { return max(j.MaxAttempts-j.Attempts+1, 1) }

// claimJobs takes the locks of up to limit due jobs of the World's task.
func (w *World) claimJobs(ctx context.Context, limit int) ([]claimedJob, error) {
	jobs, err := w.jobs.Claim(ctx, w.flowsTask, limit)
	if err != nil {
		return nil, err
	}
	claimed := make([]claimedJob, len(jobs))
	for i, job := range jobs {
		claimed[i].Job = job
		// A payload that isn't a message fails its delivery, not the claim.
		if err := json.Unmarshal(job.Payload, &claimed[i].data); err != nil {
			slog.Warn("workflow/postgres: a job's payload is not a message", "jobId", job.ID, "error", err)
		}
	}
	return claimed, nil
}

// releaseStaleJobs releases the jobs of the World's task whose locks have
// gone unrenewed for Config.JobLockStale.
func (w *World) releaseStaleJobs(ctx context.Context) error {
	released, err := w.jobs.ReleaseStale(ctx, w.flowsTask, w.jobLockStale)
	if released > 0 {
		slog.Info("workflow/postgres: released stale job locks for redelivery", "jobs", released)
	}
	return err
}

// lockedFlows returns the runs whose flows a worker is delivering, or was
// when its process stopped.
func (w *World) lockedFlows(ctx context.Context) ([]worlds.RunID, error) {
	payloads, err := w.jobs.Locked(ctx)
	if err != nil {
		return nil, err
	}
	runs := []worlds.RunID{}
	for _, payload := range payloads {
		// A job of another app's task may hold anything.
		var data messageData
		if json.Unmarshal([]byte(payload), &data) != nil {
			continue
		}
		if message, err := data.message(); err == nil && message.SerializedFlow() {
			runs = append(runs, message.RunID())
		}
	}
	return runs, nil
}

// maxJobPrefix is the longest job prefix, its deployment included: Graphile
// Worker's names are at most 128 characters, and the Workflow SDK leaves room
// for the longest name it makes of one.
const maxJobPrefix = 128 - len("flows:") - len("wrun_") - 26 - len(":executor")

// deploymentPrefix returns the job prefix of a deployment under the app's
// prefix.
func deploymentPrefix(appPrefix, deploymentID string) (string, error) {
	valid := deploymentID != "" && deploymentID != DefaultDeploymentID && len(appPrefix)+len(deploymentID)+1 <= maxJobPrefix
	for _, c := range []byte(deploymentID) {
		valid = valid && (c >= 'a' && c <= 'z' || c >= 'A' && c <= 'Z' || c >= '0' && c <= '9' || c == '.' || c == '_' || c == '@' || c == '-')
	}
	if !valid {
		return "", fmt.Errorf("workflow/postgres: invalid deployment ID %q", deploymentID)
	}
	return appPrefix + deploymentID + "_", nil
}

// errJobLost cancels a delivery whose job another worker took over.
var errJobLost = errors.New("workflow/postgres: the job's lock was lost")
