package vercelworld

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"testing"
	"time"

	"github.com/eriicafes/go-workflow"
	"github.com/eriicafes/go-workflow/internal/envelope"
	"github.com/eriicafes/go-workflow/worlds"
)

type e2eInput struct{ N int }

type e2eOutput struct {
	Sum     int
	Payload string
	Written string
}

func (e2eInput) Workflow(e2eOutput) {}

func double(_ context.Context, n int) (int, error) { return 2 * n, nil }

// writeText writes text to the run's stream.
func writeText(ctx context.Context, text string) (string, error) {
	writer, err := workflow.Writer(ctx)
	if err != nil {
		return "", err
	}
	defer writer.Close()
	if _, err := writer.Write([]byte(text)); err != nil {
		return "", err
	}
	return text, writer.CloseStream()
}

// deliverAll plays Vercel Queues' push: it pushes each message of queue to
// the consumer once it is visible, until ctx is done.
func deliverAll(ctx context.Context, t *testing.T, queue *fakeVQS, consumer http.Handler) {
	for ctx.Err() == nil {
		message, request := queue.next()
		if message == nil {
			time.Sleep(5 * time.Millisecond)
			continue
		}
		if message.deliveries > 50 {
			t.Errorf("message %s kept being redelivered: %s", message.id, message.body)
		}
		go func() {
			defer queue.pushed(message)
			consumer.ServeHTTP(httptest.NewRecorder(), request.WithContext(ctx))
		}()
	}
}

// TestWorkflowsRunEndToEnd runs workflows through the queue consumer and the
// fake backend: steps, a batch of inline steps, a timer declared under a
// cancellation context, a hook, and a stream. Waits keep only their resume
// time in the backend, so replaying past them relies on positions carried
// by operation IDs and on cancellation contexts read from the replay.
func TestWorkflowsRunEndToEnd(t *testing.T) {
	all, queue, backend := newWorlds(t, 1)
	runEndToEnd(t, all[0], queue, 20*time.Second)
	if backend.count("POST v5/runs/:id/events/batch") == 0 {
		t.Fatal("inline steps were not written as a batch")
	}
}

// TestWorkflowsRunEndToEndEncrypted runs the same workflows with the
// deployment's key set, so every payload is encrypted with the run's key.
func TestWorkflowsRunEndToEndEncrypted(t *testing.T) {
	t.Setenv("VERCEL", "1")
	t.Setenv("VERCEL_DEPLOYMENT_KEY", base64.StdEncoding.EncodeToString(bytes.Repeat([]byte{4}, 32)))
	t.Setenv("VERCEL_PROJECT_ID", "prj_e2e")
	all, queue, backend := newWorlds(t, 1)
	runEndToEnd(t, all[0], queue, 20*time.Second)
	runs, err := backend.store.RunsList(context.Background(), worlds.RunsListParams{})
	if err != nil || len(runs.Data) != 1 {
		t.Fatalf("runs = %#v err=%v", runs, err)
	}
	if envelope.Peek(runs.Data[0].Output) != envelope.PrefixEncrypted || runs.Data[0].EncryptionPublicKey == "" {
		t.Fatalf("run output %q is not encrypted", runs.Data[0].Output)
	}
}

type streamsInput struct {
	workflow.Struct[streamsOutput]
	Numbers workflow.StreamReader
}

type streamsOutput struct {
	Sum     int
	Doubled workflow.StreamReader
}

// sumAndDouble sums numbers and returns a stream of each number doubled.
func sumAndDouble(ctx context.Context, numbers workflow.StreamReader) (streamsOutput, error) {
	writer, doubled, err := workflow.NewStream(ctx)
	if err != nil {
		return streamsOutput{}, err
	}
	sum := 0
	for n, err := range workflow.Values[int](numbers) {
		if err != nil {
			return streamsOutput{}, err
		}
		sum += n
		if err := writer.WriteValue(2 * n); err != nil {
			return streamsOutput{}, err
		}
	}
	return streamsOutput{Sum: sum, Doubled: doubled}, nil
}

// TestStreamsRunEndToEndEncrypted passes a stream in a run's arguments and
// returns one a step made, with the deployment's key set: the argument
// stream's chunks are sealed to the run's public key, and the step's
// encrypted with the run's key. The step's stream then passes to another
// run, which reads a copy sealed to its own key.
func TestStreamsRunEndToEndEncrypted(t *testing.T) {
	t.Setenv("VERCEL", "1")
	t.Setenv("VERCEL_DEPLOYMENT_KEY", base64.StdEncoding.EncodeToString(bytes.Repeat([]byte{5}, 32)))
	t.Setenv("VERCEL_PROJECT_ID", "prj_e2e")
	all, queue, _ := newWorlds(t, 1)
	world := all[0]
	registry := new(workflow.Registry)
	workflow.Register(registry, func(ctx context.Context, input streamsInput) (streamsOutput, error) {
		return workflow.Step(ctx, sumAndDouble, input.Numbers)
	})
	workflow.RegisterStep(registry, sumAndDouble)
	ctx, cancel := context.WithTimeout(workflow.NewContext(context.Background(), workflow.NewClient(world)), 20*time.Second)
	defer cancel()
	go deliverAll(ctx, t, queue, Flow(world, registry))

	numbers := workflow.ReaderFrom(func(yield func(int, error) bool) {
		_ = yield(1, nil) && yield(2, nil) && yield(3, nil)
	})
	run, err := workflow.Start(ctx, streamsInput{Numbers: numbers})
	if err != nil {
		t.Fatal(err)
	}
	output, err := run.Value(ctx)
	if err != nil || output.Sum != 6 {
		t.Fatalf("output = %+v, %v", output, err)
	}
	if err := workflow.Piped(ctx, numbers); err != nil {
		t.Fatal(err)
	}
	var doubled []int
	for n, err := range workflow.Values[int](output.Doubled) {
		if err != nil {
			t.Fatal(err)
		}
		doubled = append(doubled, n)
	}
	if fmt.Sprint(doubled) != "[2 4 6]" {
		t.Fatalf("doubled = %v", doubled)
	}
	// Each stream's chunks are sealed, written from outside the run, or
	// encrypted, written by its step.
	checkStreams := func(runID string) {
		t.Helper()
		names, err := world.StreamsList(ctx, worlds.StreamsListParams{RunID: worlds.RunID(runID)})
		if err != nil || len(names) != 2 {
			t.Fatalf("streams = %q, %v", names, err)
		}
		prefixes := map[envelope.Prefix]bool{}
		for _, name := range names {
			chunks, err := world.StreamsGetChunks(ctx, worlds.StreamsGetChunksOptions{RunID: worlds.RunID(runID), Name: name})
			if err != nil || len(chunks.Data) == 0 {
				t.Fatalf("%s = %+v, %v", name, chunks, err)
			}
			frames, err := worlds.SplitStreamFrames(chunks.Data[0].Data)
			if err != nil || len(frames) == 0 {
				t.Fatalf("%s frame = %q, %v", name, chunks.Data[0].Data, err)
			}
			prefixes[envelope.Peek(frames[0])] = true
		}
		if !prefixes[envelope.PrefixSealed] || !prefixes[envelope.PrefixEncrypted] {
			t.Fatalf("stored frames = %v", prefixes)
		}
	}
	checkStreams(run.ID())

	// A reader of the run's stream passed to another run is copied into
	// it, read with the first run's key and sealed to the second's.
	again, err := workflow.Start(ctx, streamsInput{Numbers: output.Doubled})
	if err != nil {
		t.Fatal(err)
	}
	if output, err := again.Value(ctx); err != nil || output.Sum != 12 {
		t.Fatalf("second output = %+v, %v", output, err)
	}
	if err := workflow.Piped(ctx, output.Doubled); err != nil {
		t.Fatal(err)
	}
	checkStreams(again.ID())
}

// TestWorkflowsRunEndToEndLive runs the same workflows against Vercel's
// workflow backend, with Vercel Queues played locally. It needs the
// variables liveConfig reads.
func TestWorkflowsRunEndToEndLive(t *testing.T) {
	queue := &fakeVQS{}
	server := httptest.NewServer(queue)
	t.Cleanup(server.Close)
	config := liveConfig(t)
	config.QueueURL = server.URL + "/api/v3"
	world, err := New(config)
	if err != nil {
		t.Fatal(err)
	}
	// Each request to Vercel takes a round trip, so the workflows take longer.
	runEndToEnd(t, world, queue, 2*time.Minute)
}

type mailboxInput struct{ ChatID int }

func (mailboxInput) Workflow(string) {}

// TestRunInputSurvivesReplay runs a workflow whose hook token comes from its
// input, so a replay that reads the run's input back wrong reaches a
// different token than the first execution recorded.
func TestRunInputSurvivesReplay(t *testing.T) {
	all, queue, _ := newWorlds(t, 1)
	world := all[0]
	registry := new(workflow.Registry)
	workflow.Register(registry, func(ctx context.Context, input mailboxInput) (string, error) {
		hook := workflow.CreateHook[string](ctx, workflow.HookOptions{Token: fmt.Sprintf("mailbox:%d", input.ChatID)})
		return hook.Next(ctx)
	})
	ctx, cancel := context.WithTimeout(workflow.NewContext(context.Background(), workflow.NewClient(world)), 20*time.Second)
	defer cancel()
	go deliverAll(ctx, t, queue, Flow(world, registry))

	run, err := workflow.Start(ctx, mailboxInput{ChatID: 948721655})
	if err != nil {
		t.Fatal(err)
	}
	for {
		if _, err := world.HooksGetByToken(ctx, worlds.HooksGetByTokenParams{Token: "mailbox:948721655"}); err == nil {
			break
		}
		if ctx.Err() != nil {
			t.Fatalf("hook was not created: %v", ctx.Err())
		}
		time.Sleep(10 * time.Millisecond)
	}
	if err := workflow.ResumeHook(ctx, "mailbox:948721655", "hello"); err != nil {
		t.Fatal(err)
	}
	output, err := run.Value(ctx)
	if err != nil || output != "hello" {
		events, _ := world.EventsList(context.Background(), worlds.EventsListParams{RunID: worlds.RunID(run.ID())})
		for _, event := range events.Data {
			t.Logf("%s %s %s %s", event.EventID, event.EventType, event.CorrelationID, event.Data)
		}
		t.Fatalf("output = %q err=%v", output, err)
	}
}

// runEndToEnd runs the workflows on world, delivering through queue, and
// gives up after timeout.
func runEndToEnd(t *testing.T, world *World, queue *fakeVQS, timeout time.Duration) {
	registry := new(workflow.Registry)
	workflow.Register(registry, func(ctx context.Context, input e2eInput) (e2eOutput, error) {
		first, err := workflow.Step(ctx, double, input.N)
		if err != nil {
			return e2eOutput{}, err
		}
		many, err := workflow.All(ctx, double, []int{1, 2, 3})
		if err != nil {
			return e2eOutput{}, err
		}
		// The timer is declared under a cancellation context, whose
		// reference the runtime reads back from the replay.
		timerCtx, _, err := workflow.WithCancel(ctx)
		if err != nil {
			return e2eOutput{}, err
		}
		if err := workflow.Sleep(timerCtx, 30*time.Millisecond); err != nil {
			return e2eOutput{}, err
		}
		hook := workflow.CreateHook[string](ctx, workflow.HookOptions{Token: "e2e-" + workflow.GetWorkflowMetadata(ctx).RunID})
		payload, err := hook.Next(ctx)
		if err != nil {
			return e2eOutput{}, err
		}
		written, err := workflow.Step(ctx, writeText, payload)
		if err != nil {
			return e2eOutput{}, err
		}
		sum := first
		for _, value := range many {
			sum += value
		}
		return e2eOutput{Sum: sum, Payload: payload, Written: written}, nil
	})
	workflow.RegisterStep(registry, double)
	workflow.RegisterStep(registry, writeText)
	consumer := Flow(world, registry)
	ctx, cancel := context.WithTimeout(workflow.NewContext(context.Background(), workflow.NewClient(world)), timeout)
	defer cancel()
	go deliverAll(ctx, t, queue, consumer)

	run, err := workflow.Start(ctx, e2eInput{N: 5})
	if err != nil {
		t.Fatal(err)
	}
	token := "e2e-" + run.ID()
	for {
		if _, err := world.HooksGetByToken(ctx, worlds.HooksGetByTokenParams{Token: token}); err == nil {
			break
		}
		if ctx.Err() != nil {
			events, _ := world.EventsList(context.Background(), worlds.EventsListParams{RunID: worlds.RunID(run.ID())})
			for _, event := range events.Data {
				t.Logf("%s %s %s %s", event.EventID, event.EventType, event.CorrelationID, event.Data)
			}
			t.Fatalf("hook was not created: %v", ctx.Err())
		}
		time.Sleep(10 * time.Millisecond)
	}
	if err := workflow.ResumeHook(ctx, token, "hello"); err != nil {
		t.Fatal(err)
	}
	output, err := run.Value(ctx)
	if err != nil {
		events, _ := world.EventsList(context.Background(), worlds.EventsListParams{RunID: worlds.RunID(run.ID())})
		for _, event := range events.Data {
			t.Logf("%s %s %s %s", event.EventID, event.EventType, event.CorrelationID, event.Data)
		}
		t.Fatal(err)
	}
	if want := (e2eOutput{Sum: 10 + 2 + 4 + 6, Payload: "hello", Written: "hello"}); output != want {
		t.Fatalf("output = %+v, want %+v", output, want)
	}
	reader, err := run.Reader(ctx)
	if err != nil {
		t.Fatal(err)
	}
	chunk, err := reader.Next()
	if err != nil || string(chunk.Data) != "hello" {
		t.Fatalf("stream chunk = %+v err=%v", chunk, err)
	}

	// Flows of the run were serialized by their run ID, and step deliveries
	// not at all.
	queue.mu.Lock()
	keyed := 0
	for _, message := range queue.messages {
		body := readBody(t, message.body).Payload.WorkflowInvoke
		switch {
		case body.StepID != "" && message.concurrencyKey != "":
			t.Errorf("step delivery %+v has concurrency key %q", body, message.concurrencyKey)
		case body.StepID == "" && message.concurrencyKey != run.ID():
			t.Errorf("flow %+v has concurrency key %q", body, message.concurrencyKey)
		case body.StepID == "":
			keyed++
		}
	}
	queue.mu.Unlock()
	if keyed == 0 {
		t.Error("no flow was published")
	}

	// The backend kept the wait's resume time only.
	events, err := world.EventsList(ctx, worlds.EventsListParams{RunID: worlds.RunID(run.ID())})
	if err != nil {
		t.Fatal(err)
	}
	for _, event := range events.Data {
		if event.EventType != worlds.EventTypeWaitCreated {
			continue
		}
		var data worlds.DataWaitCreated
		if err := worlds.UnmarshalEventData(event.EventType, event.Data, &data); err != nil || data.ResumeAt.IsZero() {
			t.Fatalf("wait as the backend keeps it = %s err=%v", event.Data, err)
		}
	}
}

// liveConfig returns the configuration of a World on Vercel's workflow
// backend, from the variables the Workflow SDK's tests use:
// WORKFLOW_VERCEL_AUTH_TOKEN, a Vercel access token, and WORKFLOW_VERCEL_PROJECT
// and WORKFLOW_VERCEL_TEAM, the project and team to use. The World is given
// the project's newest production deployment, since the backend refuses to
// create a run without a deployment ID and a run's key is fetched for its
// deployment. It skips the test without a token.
func liveConfig(t *testing.T) Config {
	t.Helper()
	token := os.Getenv("WORKFLOW_VERCEL_AUTH_TOKEN")
	if token == "" {
		t.Skip("set WORKFLOW_VERCEL_AUTH_TOKEN to run against Vercel")
	}
	project, team := os.Getenv("WORKFLOW_VERCEL_PROJECT"), os.Getenv("WORKFLOW_VERCEL_TEAM")
	deployment, err := latestDeployment(context.Background(), token, project, team)
	if err != nil {
		t.Fatal(err)
	}
	return Config{
		BaseURL:      "http://localhost/v1/workflow",
		Topic:        "workflow",
		Token:        token,
		ProjectID:    project,
		TeamID:       team,
		DeploymentID: deployment,
	}
}

// latestDeployment returns the ID of the project's newest ready production
// deployment, through Vercel's API with token.
func latestDeployment(ctx context.Context, token, project, team string) (string, error) {
	query := url.Values{"projectId": {project}, "target": {"production"}, "state": {"READY"}, "limit": {"1"}}
	if team != "" {
		query.Set("teamId", team)
	}
	request, err := http.NewRequestWithContext(ctx, http.MethodGet, "https://api.vercel.com/v6/deployments?"+query.Encode(), nil)
	if err != nil {
		return "", err
	}
	request.Header.Set("Authorization", "Bearer "+token)
	response, err := http.DefaultClient.Do(request)
	if err != nil {
		return "", err
	}
	defer response.Body.Close()
	var answer struct {
		Deployments []struct {
			UID string `json:"uid"`
		} `json:"deployments"`
	}
	if response.StatusCode != http.StatusOK || json.NewDecoder(response.Body).Decode(&answer) != nil || len(answer.Deployments) == 0 {
		return "", fmt.Errorf("no ready production deployment of project %s: %s", project, response.Status)
	}
	return answer.Deployments[0].UID, nil
}

type lockedInput struct{ Hold time.Duration }

type lockedOutput struct {
	FencingToken uint64
	Released     bool
}

func (lockedInput) Workflow(lockedOutput) {}

// TestLocksAndRateLimitsRunEndToEnd runs two workflows that each take a slot
// of one rate limit and then hold one lock for a while, so the second of
// them waits for the rate limit's next slot and for the first to give the
// lock back, which hands the slot on.
func TestLocksAndRateLimitsRunEndToEnd(t *testing.T) {
	all, queue, backend := newWorlds(t, 1)
	world := all[0]
	registry := new(workflow.Registry)
	workflow.Register(registry, func(ctx context.Context, input lockedInput) (lockedOutput, error) {
		limit := workflow.RateLimitOptions{Key: "api", Limit: 1, Period: 500 * time.Millisecond}
		if _, err := workflow.CreateRateLimit(ctx, limit).Value(ctx); err != nil {
			return lockedOutput{}, err
		}
		slot, err := workflow.CreateLock(ctx, "orders", workflow.LockOptions{Lease: time.Minute}).Value(ctx)
		if err != nil {
			return lockedOutput{}, err
		}
		if err := workflow.Sleep(ctx, input.Hold); err != nil {
			return lockedOutput{}, err
		}
		release, err := slot.Release(ctx)
		if err != nil {
			return lockedOutput{}, err
		}
		return lockedOutput{FencingToken: slot.FencingToken, Released: release.Released}, nil
	})
	ctx, cancel := context.WithTimeout(workflow.NewContext(context.Background(), workflow.NewClient(world)), 30*time.Second)
	defer cancel()
	go deliverAll(ctx, t, queue, Flow(world, registry))

	var runs []*workflow.Run[lockedOutput]
	for range 2 {
		run, err := workflow.Start(ctx, lockedInput{Hold: time.Second})
		if err != nil {
			t.Fatal(err)
		}
		runs = append(runs, run)
	}
	tokens := map[uint64]bool{}
	waited := false
	for _, run := range runs {
		output, err := run.Value(ctx)
		events, _ := world.EventsList(context.Background(), worlds.EventsListParams{RunID: worlds.RunID(run.ID())})
		if err != nil || !output.Released || output.FencingToken == 0 {
			for _, event := range events.Data {
				t.Logf("%s %s %s %s", event.EventID, event.EventType, event.CorrelationID, event.Data)
			}
			t.Fatalf("output = %+v err=%v, want a released slot", output, err)
		}
		tokens[output.FencingToken] = true
		for _, event := range events.Data {
			var created worlds.DataLockCreated
			if event.EventType == worlds.EventTypeLockCreated && worlds.UnmarshalEventData(event.EventType, event.Data, &created) == nil && created.RetryAt != nil {
				waited = true
			}
		}
	}
	if len(tokens) != 2 {
		t.Fatalf("fencing tokens = %v, want one per run", tokens)
	}
	if !waited {
		t.Fatal("no run waited for the lock")
	}
	if backend.count("POST v5/runs/:id/events/lock_created") == 0 || backend.count("POST v5/runs/:id/events/rate_created") == 0 {
		t.Fatal("no lock or rate limit call was written")
	}
}
