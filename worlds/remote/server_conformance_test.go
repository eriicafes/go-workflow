package remoteworld_test

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"net"
	"net/http"
	"os"
	"slices"
	"testing"
	"time"

	"github.com/eriicafes/go-workflow"
	"github.com/eriicafes/go-workflow/worlds"
	remoteworld "github.com/eriicafes/go-workflow/worlds/remote"
	"github.com/eriicafes/go-workflow/worlds/rpc"
	"github.com/eriicafes/workflow-sdk-native/go/protocol"
)

// The tests of a server in another process, such as another SDK's.
// WORLD_REMOTE_SERVER is its URL, without which they are skipped,
// WORKFLOW_REMOTE_TOKEN its token, and WORLD_REMOTE_FLOW_ADDR the address it
// posts deliveries to, at the default flow path.

func connectServer(t *testing.T) *remoteworld.World {
	t.Helper()
	url := os.Getenv("WORLD_REMOTE_SERVER")
	if url == "" {
		t.Skip("WORLD_REMOTE_SERVER is not set")
	}
	world, err := remoteworld.Connect(t.Context(), rpc.NewClient(url, rpc.WithToken(os.Getenv("WORKFLOW_REMOTE_TOKEN"))), remoteworld.Config{PublicURL: "https://app.example.com"})
	if err != nil {
		t.Fatal(err)
	}
	return world
}

type crossOrder struct{ Token string }

func (crossOrder) Workflow(string) {}

type crossApproval struct{ By string }

func double(_ context.Context, quantity int) (int, error) { return quantity * 2, nil }

func refuse(context.Context, int) (int, error) {
	return 0, workflow.FatalError(errors.New("refused"))
}

var crossFunctions = func() *workflow.Registry {
	r := new(workflow.Registry)
	workflow.Register(r, func(ctx context.Context, input crossOrder) (string, error) {
		if err := workflow.Sleep(ctx, 50*time.Millisecond); err != nil {
			return "", err
		}
		quantity, err := workflow.Step(ctx, double, 2)
		if err != nil {
			return "", err
		}
		hook := workflow.CreateHook[crossApproval](ctx, workflow.HookOptions{Token: input.Token})
		approval, err := hook.Next(ctx)
		if err != nil {
			return "", err
		}
		_, refused := workflow.Step(ctx, refuse, 1)
		return fmt.Sprintf("%d %s %t", quantity, approval.By, refused != nil), nil
	})
	workflow.RegisterStep(r, double)
	workflow.RegisterStep(r, refuse)
	return r
}()

func TestServerRunsAWorkflow(t *testing.T) {
	world := connectServer(t)
	listener, err := net.Listen("tcp", cmp.Or(os.Getenv("WORLD_REMOTE_FLOW_ADDR"), "127.0.0.1:0"))
	if err != nil {
		t.Fatal(err)
	}
	app := &http.Server{Handler: remoteworld.Handler(world, crossFunctions)}
	go app.Serve(listener)
	t.Cleanup(func() { app.Close() })

	ctx, cancel := context.WithTimeout(workflow.NewContext(context.Background(), world), 30*time.Second)
	defer cancel()
	token := fmt.Sprintf("cross-go:%d", time.Now().UnixNano())
	run, err := workflow.Start(ctx, crossOrder{Token: token})
	if err != nil {
		t.Fatal(err)
	}
	runID := worlds.RunID(run.ID())
	attributes, err := world.RunsSetAttributes(ctx, worlds.RunsSetAttributesInput{RunID: runID, Changes: []worlds.AttributeChange{{Key: "owner", Value: new("ada")}}})
	if err != nil || attributes.Attributes["owner"] != "ada" {
		t.Fatalf("attributes = %v, err = %v", attributes, err)
	}
	for {
		if err = workflow.ResumeHook(ctx, token, crossApproval{By: "ada"}); err == nil {
			break
		}
		if ctx.Err() != nil {
			t.Fatal(err)
		}
		time.Sleep(20 * time.Millisecond)
	}
	if output, err := run.Value(ctx); err != nil || output != "4 ada true" {
		t.Fatalf("output = %q, err = %v", output, err)
	}

	missing := worlds.NewRunID()
	runs, err := worlds.GetRuns(ctx, world, worlds.RunsGetManyInput{RunIDs: []worlds.RunID{missing, runID}})
	if err != nil || len(runs) != 2 || runs[0] != nil || runs[1] == nil || runs[1].RunID != runID {
		t.Fatalf("runs = %v, err = %v", runs, err)
	}
	none, err := world.RunsList(ctx, worlds.RunsListInput{Status: []worlds.Status{}})
	if err != nil || len(none.Data) != 0 {
		t.Fatalf("runs of no status = %v, err = %v", none.Data, err)
	}
	listed, err := world.Analytics().RunsList(ctx, worlds.AnalyticsRunsListInput{WorkflowName: runs[1].WorkflowName, Status: []worlds.Status{worlds.StatusCompleted}})
	if err != nil || !slices.ContainsFunc(listed.Data, func(run worlds.AnalyticsRun) bool { return run.RunID == runID }) {
		t.Fatalf("completed runs = %v, err = %v", listed.Data, err)
	}
	cancelled, err := worlds.CancelRuns(ctx, world, worlds.RunsCancelManyInput{RunIDs: []worlds.RunID{missing, runID}})
	if err != nil {
		t.Fatal(err)
	}
	want := []worlds.RunsCancelResult{{RunID: missing, Outcome: worlds.CancelNotFound}, {RunID: runID, Outcome: worlds.CancelNotCancellable, Status: worlds.StatusCompleted}}
	if !slices.Equal(cancelled.Results, want) {
		t.Fatalf("cancelled = %+v, want %+v", cancelled.Results, want)
	}

	if !world.Features().EventsFeed {
		t.Fatal("the server pushes no events")
	}
	// The feed ends at the hook resume, after the events before it.
	type item struct {
		event worlds.Event
		err   error
	}
	feed := make(chan item, 64)
	unsubscribe := world.EventsSubscribe(ctx, runID, 1, func(event worlds.Event) { feed <- item{event: event} }, func(err error) { feed <- item{err: err} })
	defer unsubscribe()
	for slot := uint64(2); slot <= 4; slot++ {
		select {
		case next := <-feed:
			if next.err != nil {
				t.Fatal(next.err)
			}
			if next.event.EventID != worlds.EventIDForSlot(slot) {
				t.Fatalf("event = %s, want slot %d", next.event.EventID, slot)
			}
		case <-ctx.Done():
			t.Fatal("no event")
		}
	}
}

func TestServerStreams(t *testing.T) {
	world := connectServer(t)
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	runID := worlds.NewRunID()
	name := "strm_" + string(runID)
	written := make(chan error, 1)
	go func() {
		session, err := world.StreamsCreateWriteSession(ctx, worlds.StreamsCreateWriteSessionInput{RunID: runID, Name: name, WriterID: worlds.NewWriterID()})
		for index := 0; index < 5 && err == nil; index++ {
			err = session.Write(ctx, index, [][]byte{fmt.Append(nil, index)})
			time.Sleep(10 * time.Millisecond)
		}
		if err == nil {
			err = session.Close(ctx)
		}
		written <- err
	}()
	for _, start := range []int{0, 2} {
		// A page's cursor goes on after it while the stream is open.
		var read, want []string
		for index := start; index < 5; index++ {
			want = append(want, fmt.Sprint(index))
		}
		input := worlds.StreamsGetChunksInput{RunID: runID, Name: name, StartIndex: start, Wait: time.Second}
		for {
			page, err := world.StreamsGetChunks(ctx, input)
			if err != nil {
				t.Fatal(err)
			}
			for _, chunk := range page.Data {
				read = append(read, string(chunk.Data))
			}
			if page.Done && !page.HasMore {
				break
			}
			input.Cursor = page.Cursor
		}
		if !slices.Equal(read, want) {
			t.Fatalf("read from %d = %q, want %q", start, read, want)
		}
	}
	if err := <-written; err != nil {
		t.Fatal(err)
	}
}

func TestServerNamesItsErrors(t *testing.T) {
	world := connectServer(t)
	ctx := t.Context()
	if _, err := world.RunsGet(ctx, worlds.RunsGetInput{RunID: worlds.NewRunID()}); !errors.Is(err, worlds.ErrRunNotFound) {
		t.Errorf("a missing run: %v", err)
	}
	runID := worlds.NewRunID()
	create := worlds.EventsCreateRunInput{RunID: runID, WorkflowName: "errors", Input: []byte("[]")}
	if _, err := world.EventsCreateRun(ctx, create); err != nil {
		t.Fatal(err)
	}
	if _, err := world.StepsGet(ctx, worlds.StepsGetInput{RunID: runID, StepID: "step_missing"}); !errors.Is(err, worlds.ErrStepNotFound) {
		t.Errorf("a missing step: %v", err)
	}
	if _, err := world.EventsGet(ctx, worlds.EventsGetInput{RunID: runID, EventID: worlds.EventIDForSlot(99)}); !errors.Is(err, worlds.ErrEventNotFound) {
		t.Errorf("a missing event: %v", err)
	}
	if _, err := world.EventsCreateRun(ctx, worlds.EventsCreateRunInput{RunID: "wrun_not_a_ulid", WorkflowName: "errors"}); !errors.Is(err, worlds.ErrEventInvalid) {
		t.Errorf("an invalid run ID: %v", err)
	}
	if _, err := world.EventsCreateRun(ctx, create); !errors.Is(err, worlds.ErrRunAlreadyExists) {
		t.Errorf("a run that exists: %v", err)
	}
	if err := worlds.CancelRun(ctx, world, runID, ""); err != nil {
		t.Fatal(err)
	}
	data, err := protocol.Marshal(protocol.StepCreatedData{StepName: "a"})
	if err != nil {
		t.Fatal(err)
	}
	_, err = world.EventsCreate(ctx, worlds.EventsCreateInput{RunID: runID, Event: worlds.EventsCreateRequest{EventType: worlds.EventTypeStepCreated, CorrelationID: "step_a", Data: data}})
	expired, ok := errors.AsType[*worlds.RunExpiredError](err)
	if !ok || !errors.Is(err, worlds.ErrEntityConflict) || expired.RunID != runID || expired.RunStatus != worlds.StatusCancelled {
		t.Errorf("a step of a finished run: %v (%+v)", err, expired)
	}
	if _, err := world.RunsDeleteDataMany(ctx, worlds.RunsDeleteDataManyInput{}); !errors.Is(err, worlds.ErrDeleteDataInvalid) {
		t.Errorf("no runs to delete the data of: %v", err)
	}
}
