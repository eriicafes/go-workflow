// Package localtest opens Local Worlds for the module's tests, each in its
// own temporary directory, as the Workflow SDK's tests run on world-local.
// A Manual World holds its deliveries for the test to execute, a Keyed
// World encrypts each run's payloads with the key a function gives, and a
// Pushing World pushes each run's events as they commit.
package localtest

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/oklog/ulid/v2"

	"github.com/eriicafes/go-workflow/core"
	"github.com/eriicafes/go-workflow/worlds"
	localworld "github.com/eriicafes/go-workflow/worlds/local"
)

// BaseURL is the base URL of the test Worlds' runs.
const BaseURL = "http://localhost:3000"

// Option sets up a World's Config.
type Option func(*localworld.Config)

// WithClock makes the World decide calls by now, rather than time.Now.
// Deliveries and waiting reads keep to time.Now.
func WithClock(now func() time.Time) Option {
	return func(config *localworld.Config) { config.Now = now }
}

// New returns a Local World that executes deliveries with executor, nil
// failing each run as unregistered, closed when the test ends. It fails the test when the World doesn't
// open, as for an executor without workflow functions.
func New(t testing.TB, executor worlds.Executor, options ...Option) *localworld.World {
	t.Helper()
	world, err := open(t, executor, options)
	if err != nil {
		t.Fatal(err)
	}
	return world
}

// Manual is a Local World that holds its deliveries rather than executing
// them. A test executes each with QueuedMessages and acknowledges it with
// Acknowledge.
type Manual struct {
	*localworld.World

	mu     sync.Mutex
	queued []QueueMessage
}

// QueueMessage is a delivery the World holds. A test that executes it
// acknowledges it by passing ID to Acknowledge.
type QueueMessage struct {
	ID      string
	Message worlds.QueuePayload
	Meta    worlds.QueueMeta
	// Input is what the delivery was queued with.
	Input worlds.QueueParams
}

// ErrMessageNotFound is returned for a delivery the World doesn't hold.
var ErrMessageNotFound = errors.New("localtest: queue message not found")

// NewManual returns a Manual World, closed when the test ends.
func NewManual(t testing.TB, options ...Option) *Manual {
	t.Helper()
	world, err := open(t, nil, options)
	if err != nil {
		t.Fatal(err)
	}
	return &Manual{World: world}
}

// Queue holds the delivery. A delivery with an idempotency key is held
// once while it lives.
func (m *Manual) Queue(ctx context.Context, input worlds.QueueParams) (worlds.QueueResult, error) {
	if err := ctx.Err(); err != nil {
		return worlds.QueueResult{}, err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if key := input.Opts.IdempotencyKey; key != "" {
		for _, message := range m.queued {
			if message.Input.Opts.IdempotencyKey == key {
				return worlds.QueueResult{MessageID: message.ID}, nil
			}
		}
	}
	id := ulid.Make().String()
	m.queued = append(m.queued, QueueMessage{
		ID:      id,
		Message: input.Message,
		Meta: worlds.QueueMeta{
			QueueName:     input.QueueName,
			MessageID:     id,
			CreatedAt:     time.Now().UTC(),
			DeploymentID:  input.Opts.DeploymentID,
			Attempt:       1,
			DeliveryCount: 1,
		},
		Input: input,
	})
	return worlds.QueueResult{MessageID: id}, nil
}

// QueueBatch holds the items one after another, and reports an item that
// failed in its result.
func (m *Manual) QueueBatch(ctx context.Context, input worlds.QueueBatchParams) ([]worlds.QueueBatchResult, error) {
	return worlds.QueueEach(ctx, m.Queue, input), nil
}

// QueuedMessages returns the deliveries the World holds, in the order they
// were queued.
func (m *Manual) QueuedMessages() []QueueMessage {
	m.mu.Lock()
	defer m.mu.Unlock()
	return append([]QueueMessage(nil), m.queued...)
}

// Queued returns the inputs of the deliveries the World holds, in the order
// they were queued.
func (m *Manual) Queued() []worlds.QueueParams {
	m.mu.Lock()
	defer m.mu.Unlock()
	values := make([]worlds.QueueParams, len(m.queued))
	for index, message := range m.queued {
		values[index] = message.Input
	}
	return values
}

// Acknowledge removes the delivery identified by id, once the test has
// executed it.
func (m *Manual) Acknowledge(ctx context.Context, id string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	for index, message := range m.queued {
		if message.ID == id {
			m.queued = append(m.queued[:index], m.queued[index+1:]...)
			return nil
		}
	}
	return ErrMessageNotFound
}

// Redeliver puts back the delivery identified by id, which executing it
// returned a result with a Timeout for: it moves to the back of the queue
// with its DeliveryCount raised, and its Attempt raised unless timeout is
// zero, a handoff.
func (m *Manual) Redeliver(ctx context.Context, id string, timeout time.Duration) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	for index, message := range m.queued {
		if message.ID != id {
			continue
		}
		m.queued = append(m.queued[:index], m.queued[index+1:]...)
		message.Meta.DeliveryCount++
		if timeout > 0 {
			message.Meta.Attempt++
		}
		m.queued = append(m.queued, message)
		return nil
	}
	return ErrMessageNotFound
}

// Keyed is a Local World that encrypts each run's payloads with the key a
// function gives, as the Workflow SDK's tests give a World a
// getEncryptionKeyForRun.
type Keyed struct {
	*localworld.World

	key worlds.EncryptionKeyFunc
}

// NewKeyed returns a Keyed World that executes deliveries with executor,
// closed when the test ends.
func NewKeyed(t testing.TB, executor worlds.Executor, key worlds.EncryptionKeyFunc, options ...Option) *Keyed {
	t.Helper()
	keyed := &Keyed{key: key}
	// Deliveries execute on a runtime of the Keyed World, which reads the
	// run's key.
	runtime := core.NewRuntime(keyed, core.WithBaseURL(BaseURL))
	bound := executorFunc(func(ctx context.Context, _ worlds.Runtime, message worlds.QueuePayload, meta worlds.QueueMeta) (worlds.QueueHandlerResult, error) {
		return worlds.BoundExecutor{Executor: executor, Runtime: runtime}.Execute(ctx, message, meta)
	})
	if err := worlds.CheckExecutor(executor); err != nil {
		t.Fatal(err)
	}
	world, err := open(t, bound, options)
	if err != nil {
		t.Fatal(err)
	}
	keyed.World = world
	return keyed
}

// EncryptionKeyForRun returns the run's key.
func (k *Keyed) EncryptionKeyForRun(ctx context.Context, runID worlds.RunID, deploymentID string) ([]byte, error) {
	return k.key(ctx, runID, deploymentID)
}

// Pushing is a Local World that pushes each run's events as they commit
// (worlds.EventsSubscriber), as the Postgres and Vercel Worlds do. It finds
// them by reading the log every few milliseconds.
type Pushing struct {
	*localworld.World
}

// NewPushing returns a Pushing World that executes deliveries with
// executor, closed when the test ends.
func NewPushing(t testing.TB, executor worlds.Executor, options ...Option) *Pushing {
	t.Helper()
	pushing := &Pushing{}
	runtime := core.NewRuntime(pushing, core.WithBaseURL(BaseURL))
	bound := executorFunc(func(ctx context.Context, _ worlds.Runtime, message worlds.QueuePayload, meta worlds.QueueMeta) (worlds.QueueHandlerResult, error) {
		return worlds.BoundExecutor{Executor: executor, Runtime: runtime}.Execute(ctx, message, meta)
	})
	if err := worlds.CheckExecutor(executor); err != nil {
		t.Fatal(err)
	}
	world, err := open(t, bound, options)
	if err != nil {
		t.Fatal(err)
	}
	pushing.World = world
	return pushing
}

// Features reports the Local World's features and EventsFeed.
func (p *Pushing) Features() worlds.Features {
	features := p.World.Features()
	features.EventsFeed = true
	return features
}

// EventsSubscribe pushes the run's events after afterSlot as they commit.
func (p *Pushing) EventsSubscribe(ctx context.Context, runID worlds.RunID, afterSlot uint64, onEvent func(worlds.Event), onError func(error)) func() {
	return worlds.FeedEvents(ctx, p, runID, afterSlot, PollChanges, onEvent, onError)
}

// PollChanges stands in for a World's change notification, for
// worlds.FeedEvents: it wakes the feed every few milliseconds.
func PollChanges() (<-chan struct{}, func()) {
	changed := make(chan struct{})
	timer := time.AfterFunc(5*time.Millisecond, func() { close(changed) })
	return changed, func() { timer.Stop() }
}

type executorFunc func(ctx context.Context, runtime worlds.Runtime, message worlds.QueuePayload, meta worlds.QueueMeta) (worlds.QueueHandlerResult, error)

func (f executorFunc) Execute(ctx context.Context, runtime worlds.Runtime, message worlds.QueuePayload, meta worlds.QueueMeta) (worlds.QueueHandlerResult, error) {
	return f(ctx, runtime, message, meta)
}

func open(t testing.TB, executor worlds.Executor, options []Option) (*localworld.World, error) {
	// Everything but the directory and base URL is the Local World's
	// default, read from the environment as it reads it.
	config := localworld.Config{Dir: t.TempDir(), BaseURL: BaseURL}
	for _, option := range options {
		option(&config)
	}
	if executor == nil {
		// A nil executor would deliver to an app's flow route; a test's World
		// executes in process, failing each run as unregistered.
		executor = worlds.Functions{}
	}
	world, err := localworld.Open(config, executor)
	if err != nil {
		return nil, err
	}
	if err := world.Prepare(context.Background()); err != nil {
		return nil, err
	}
	t.Cleanup(func() { _ = world.Close() })
	return world, nil
}
