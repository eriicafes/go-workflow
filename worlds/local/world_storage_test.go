package localworld

import (
	"bytes"
	"cmp"
	"context"
	"encoding/base64"
	"errors"
	"fmt"
	"math/rand/v2"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/eriicafes/go-workflow/worlds"
	"github.com/eriicafes/workflow-sdk-native/go/protocol"
)

// TestEntityPages checks steps page by creation time in milliseconds, then ID,
// with a "<time>|<id>" cursor.
func TestEntityPages(t *testing.T) {
	t.Parallel()
	first := time.Date(2026, 1, 2, 3, 4, 5, 6_000_000, time.UTC)
	world := storageWorld(t, Config{})
	storeRows(t, world, func(s *store) error {
		return errors.Join(
			s.putStep(worlds.Step{RunID: "run", StepID: "b", CreatedAt: first}),
			// Created later within the millisecond, but ordered by ID.
			s.putStep(worlds.Step{RunID: "run", StepID: "a", CreatedAt: first.Add(900 * time.Microsecond)}),
			s.putStep(worlds.Step{RunID: "run", StepID: "d", CreatedAt: first.Add(2 * time.Millisecond)}),
			s.putStep(worlds.Step{RunID: "run", StepID: "c", CreatedAt: first.Add(time.Millisecond)}),
		)
	})
	for _, test := range []struct {
		name       string
		runID      worlds.RunID
		pagination worlds.PaginationOptions
		ids        string
		more       bool
		cursor     string
	}{
		{"first page", "run", worlds.PaginationOptions{Limit: 2, SortOrder: worlds.SortOrderAscending}, "ab", true, "2026-01-02T03:04:05.006Z|b"},
		{"second page", "run", worlds.PaginationOptions{Limit: 2, SortOrder: worlds.SortOrderAscending, Cursor: "2026-01-02T03:04:05.006Z|b"}, "cd", false, "2026-01-02T03:04:05.008Z|d"},
		{"descending page", "run", worlds.PaginationOptions{Limit: 3, SortOrder: worlds.SortOrderDescending}, "dcb", true, "2026-01-02T03:04:05.006Z|b"},
		{"descending rest", "run", worlds.PaginationOptions{SortOrder: worlds.SortOrderDescending, Cursor: "2026-01-02T03:04:05.006Z|b"}, "a", false, "2026-01-02T03:04:05.006Z|a"},
		// A cursor without an ID passes every record of its millisecond.
		{"time cursor", "run", worlds.PaginationOptions{SortOrder: worlds.SortOrderAscending, Cursor: "2026-01-02T03:04:05.006Z"}, "cd", false, "2026-01-02T03:04:05.008Z|d"},
		{"time cursor with a separator", "run", worlds.PaginationOptions{SortOrder: worlds.SortOrderDescending, Cursor: "2026-01-02T03:04:05.007Z|"}, "ba", false, "2026-01-02T03:04:05.006Z|a"},
		// A cursor that does not parse starts from the first page.
		{"invalid cursor", "run", worlds.PaginationOptions{Limit: 1, SortOrder: worlds.SortOrderAscending, Cursor: "bm9wZQ"}, "a", true, "2026-01-02T03:04:05.006Z|a"},
		{"cursor of the last record", "run", worlds.PaginationOptions{SortOrder: worlds.SortOrderAscending, Cursor: "2026-01-02T03:04:05.008Z|d"}, "", false, ""},
		// A page holds at least one record.
		{"negative limit", "run", worlds.PaginationOptions{Limit: -5, SortOrder: worlds.SortOrderAscending}, "a", true, "2026-01-02T03:04:05.006Z|a"},
		{"no records", "other", worlds.PaginationOptions{}, "", false, ""},
	} {
		page, err := world.StepsList(context.Background(), worlds.StepsListInput{RunID: test.runID, Pagination: test.pagination})
		if err != nil {
			t.Fatal(err)
		}
		ids := ""
		for _, step := range page.Data {
			ids += string(step.StepID)
		}
		if page.Data == nil || ids != test.ids || page.HasMore != test.more || page.Cursor != test.cursor {
			t.Errorf("%s = %q more=%v cursor=%q, want %q more=%v cursor=%q", test.name, ids, page.HasMore, page.Cursor, test.ids, test.more, test.cursor)
		}
	}
}

// TestListsMatchASortOfEveryRow walks the pages of random runs, steps and
// hooks, in random orders and with random filters and limits, while more are
// stored between pages, and checks each page against sorting and cutting
// every row that matches.
func TestListsMatchASortOfEveryRow(t *testing.T) {
	t.Parallel()
	const seeds, walks = 4, 40
	statuses := []worlds.Status{worlds.StatusPending, worlds.StatusRunning, worlds.StatusCompleted, worlds.StatusFailed, worlds.StatusCancelled}
	for seed := range uint64(seeds) {
		random := rand.New(rand.NewPCG(seed, 1))
		now := time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)
		world := storageWorld(t, Config{Tag: []string{"", "tag"}[seed%2], Now: func() time.Time { return now }})
		var runs, steps, hooks []row
		runStatus := map[worlds.RunID]worlds.Status{}
		runIDs := []worlds.RunID{"missing"}
		// add stores count records of each kind. Few distinct times make ties.
		add := func(count int) {
			storeRows(t, world, func(s *store) error {
				for range count {
					at := now.Add(time.Duration(random.IntN(30)-60) * time.Millisecond)
					suffix := fmt.Sprintf("%08x", random.Uint32())
					run := worlds.Run{RunID: worlds.RunID("run_" + suffix), WorkflowName: []string{"a", "b"}[random.IntN(2)], Status: statuses[random.IntN(len(statuses))], CreatedAt: at}
					writer := *s
					if random.IntN(3) == 0 {
						writer.tag = "other"
					}
					if err := writer.putRun(runRecord{Run: run, EventCount: 1, SeqInBand: 1}); err != nil {
						return err
					}
					runs = append(runs, row{at: at, id: string(run.RunID), runID: run.RunID, workflowName: run.WorkflowName, status: run.Status})
					runStatus[run.RunID] = run.Status
					runIDs = append(runIDs, run.RunID)

					runID := runIDs[random.IntN(min(len(runIDs), 4))]
					step := worlds.Step{RunID: runID, StepID: worlds.StepID("step_" + suffix), CreatedAt: at}
					if err := s.putStep(step); err != nil {
						return err
					}
					steps = append(steps, row{at: at, id: string(step.StepID), runID: runID})

					hook := worlds.Hook{HookID: worlds.HookID("hook_" + suffix), RunID: runIDs[random.IntN(len(runIDs))], Token: suffix, CreatedAt: at}
					if random.IntN(3) == 0 {
						hook.RunID = runID
					}
					if random.IntN(3) == 0 {
						hook.TokenRetentionUntil = new(now.Add(time.Duration(random.IntN(3)-1) * time.Second))
					}
					if err := writer.putHook(hook); err != nil {
						return err
					}
					disposed := random.IntN(4) == 0
					if disposed {
						if err := s.putDisposal(hook.HookID, &disposalRecord{RunID: hook.RunID}); err != nil {
							return err
						}
					}
					status, found := runStatus[hook.RunID]
					retained := hook.TokenRetentionUntil != nil && hook.TokenRetentionUntil.After(now)
					if !disposed && (retained || found && !status.Terminal()) {
						hooks = append(hooks, row{at: at, id: string(hook.HookID), runID: hook.RunID})
					}
				}
				return nil
			})
		}
		add(400)
		for range walks {
			pagination := worlds.PaginationOptions{Limit: []int{0, 1, 7, 120}[random.IntN(4)], SortOrder: []worlds.SortOrder{"", worlds.SortOrderAscending, worlds.SortOrderDescending}[random.IntN(3)]}
			if random.IntN(3) == 0 {
				at := now.Add(time.Duration(random.IntN(30)-60) * time.Millisecond).Format(cursorTime)
				pagination.Cursor = []string{at, at + "|", at + "|run_8", at + "|step_8|x", "nope", "|run_8"}[random.IntN(6)]
			}
			runID := runIDs[random.IntN(4)]
			workflowName := []string{"", "a", "none"}[random.IntN(3)]
			var filter []worlds.Status
			for range random.IntN(4) {
				filter = append(filter, statuses[random.IntN(len(statuses))])
			}
			kind := random.IntN(3)
			for pages := 0; pages < 8; pages++ {
				var got, want worlds.PaginatedResponse[row]
				var err error
				switch kind {
				case 0:
					var page worlds.PaginatedResponse[worlds.Run]
					page, err = world.RunsList(context.Background(), worlds.RunsListInput{WorkflowName: workflowName, Status: filter, Pagination: pagination})
					got = rowPage(page, func(run worlds.Run) row {
						return row{run.CreatedAt, string(run.RunID), run.RunID, run.WorkflowName, run.Status}
					})
					want = sortedPage(runs, pagination.WithDefaults(worlds.SortOrderDescending, 200), func(run row) bool {
						return (workflowName == "" || run.workflowName == workflowName) && (filter == nil || slices.Contains(filter, run.status))
					})
				case 1:
					var page worlds.PaginatedResponse[worlds.Step]
					page, err = world.StepsList(context.Background(), worlds.StepsListInput{RunID: runID, Pagination: pagination})
					got = rowPage(page, func(step worlds.Step) row { return row{at: step.CreatedAt, id: string(step.StepID), runID: step.RunID} })
					want = sortedPage(steps, pagination.WithDefaults(worlds.SortOrderDescending, 20), func(step row) bool { return step.runID == runID })
				default:
					of := runID
					if workflowName == "" {
						of = ""
					}
					var page worlds.PaginatedResponse[worlds.Hook]
					page, err = world.HooksList(context.Background(), worlds.HooksListInput{RunID: of, Pagination: pagination})
					got = rowPage(page, func(hook worlds.Hook) row { return row{at: hook.CreatedAt, id: string(hook.HookID), runID: hook.RunID} })
					want = sortedPage(hooks, pagination.WithDefaults(worlds.SortOrderAscending, 20), func(hook row) bool { return of == "" || hook.runID == of })
				}
				if err != nil {
					t.Fatal(err)
				}
				if !reflect.DeepEqual(got, want) {
					t.Fatalf("seed %d: kind %d of run %q, workflow %q, statuses %v, %+v:\n got %+v\nwant %+v", seed, kind, runID, workflowName, filter, pagination, got, want)
				}
				if !got.HasMore {
					break
				}
				pagination.Cursor = got.Cursor
				if random.IntN(4) == 0 {
					add(3)
				}
			}
		}
	}
}

// TestListsSeekTheirIndexes checks a page of runs or hooks is read in an
// index's order from its cursor, not by sorting the table.
func TestListsSeekTheirIndexes(t *testing.T) {
	t.Parallel()
	world := storageWorld(t, Config{})
	page := pageQuery(worlds.PaginationOptions{Limit: 20, SortOrder: worlds.SortOrderDescending, Cursor: "2026-01-02T03:04:05.006Z|id"})
	for statement, want := range map[string]string{
		"SELECT doc FROM runs WHERE 1 = 1":  "SEARCH runs USING INDEX runs_by_created ((created_at,run_id)<(?,?))",
		"SELECT doc FROM hooks WHERE 1 = 1": "SEARCH hooks USING INDEX hooks_by_created ((created_at,hook_id)<(?,?))",
	} {
		column := "run_id"
		if strings.Contains(statement, "hooks") {
			column = "hook_id"
		}
		clauses, args := page.clauses(column)
		rows, err := world.db.read.Query("EXPLAIN QUERY PLAN "+statement+clauses, args...)
		if err != nil {
			t.Fatal(err)
		}
		var plan []string
		for rows.Next() {
			var id, parent, unused int
			var detail string
			if err := rows.Scan(&id, &parent, &unused, &detail); err != nil {
				t.Fatal(err)
			}
			plan = append(plan, detail)
		}
		if err := errors.Join(rows.Err(), rows.Close()); err != nil {
			t.Fatal(err)
		}
		if !slices.Equal(plan, []string{want}) {
			t.Errorf("plan of %s%s = %q, want %q", statement, clauses, plan, want)
		}
	}
}

func TestEventCursor(t *testing.T) {
	t.Parallel()
	id := string(worlds.EventIDForSlot(7))
	for cursor, want := range map[string]int{
		"":                                 0,
		"key:" + id:                        7,
		id:                                 7,
		"2026-01-02T03:04:05.006Z|" + id:   7,
		"key:nope":                         0,
		"7":                                0,
		"2026-01-02T03:04:05.006Z|missing": 0,
	} {
		if got := eventCursor(cursor); got != want {
			t.Errorf("eventCursor(%q) = %d, want %d", cursor, got, want)
		}
	}
}

func TestChunkCursor(t *testing.T) {
	t.Parallel()
	// base64 of {"i":3}.
	if cursor := chunkCursor(3); cursor != "eyJpIjozfQ==" {
		t.Fatalf("chunkCursor(3) = %q", cursor)
	}
	for cursor, want := range map[string]int{
		chunkCursor(0):  0,
		chunkCursor(12): 12,
		"5":             5,
		"-5":            0,
		"":              0,
		"not a cursor":  0,
		"eyJpIjotMX0=":  0, // {"i":-1}
		"bm9wZQ==":      0, // nope
	} {
		if got := parseChunkCursor(cursor); got != want {
			t.Errorf("parseChunkCursor(%q) = %d, want %d", cursor, got, want)
		}
	}
}

func TestCheckID(t *testing.T) {
	t.Parallel()
	for _, id := range []string{"wrun_01JZ", "step_a", "hook-1", "evnt_00000000000000000000000001"} {
		if err := checkID("ID", id); err != nil {
			t.Errorf("checkID(%q) = %v", id, err)
		}
	}
	for _, id := range []string{"", "a.b", "a/b", `a\b`, "a\x00b", ".."} {
		if err := checkID("ID", id); !errors.Is(err, worlds.ErrEventInvalid) {
			t.Errorf("checkID(%q) = %v, want ErrEventInvalid", id, err)
		}
	}
}

// TestDeleteDataDeletesAgain checks deleting the data of a run whose data
// was deleted before reports already_deleted, keeps the run's first
// ExpiredAt, and still deletes what is left of it.
func TestDeleteDataDeletesAgain(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	world := storageWorld(t, Config{})
	runID := startedRun(t, world)
	appendEvent(t, world, runID, worlds.EventTypeStepCreated, "step_a", protocol.StepCreatedData{StepName: "a", Input: []byte("input")})
	appendEvent(t, world, runID, worlds.EventTypeRunCancelled, "", nil)
	writer := worlds.StreamsCreateWriteSessionInput{RunID: runID, Name: "written", WriterID: worlds.NewWriterID()}
	if duplicate, err := world.writeStream(ctx, writer, 0, [][]byte{[]byte("a")}); err != nil || duplicate {
		t.Fatalf("write: duplicate = %v err=%v", duplicate, err)
	}
	first, err := world.RunsDeleteDataMany(ctx, worlds.RunsDeleteDataManyInput{RunIDs: []worlds.RunID{runID, "wrun_a.b"}})
	if err != nil || first.Results[0].Outcome != worlds.DeleteDataDeleted {
		t.Fatalf("first deletion = %#v err=%v", first, err)
	}
	if writers := scalar[int](t, world, "SELECT count(*) FROM stream_writers"); writers != 0 {
		t.Fatalf("stream writers after the deletion = %d", writers)
	}
	// No run is stored under an unsafe ID.
	if first.Results[1].Outcome != worlds.DeleteDataNotFound {
		t.Fatalf("deletion of an unsafe ID = %#v", first.Results[1])
	}
	deleted, err := world.RunsGet(ctx, worlds.RunsGetInput{RunID: runID})
	if err != nil || deleted.ExpiredAt == nil {
		t.Fatalf("deleted run = %#v err=%v", deleted, err)
	}
	// Data an earlier deletion left behind: a chunk of the run's stream.
	if _, err := world.db.write.ExecContext(ctx, "INSERT INTO stream_chunks (name, idx, run_id, data, eof) VALUES ('left', 1, ?, x'61', 0)", string(runID)); err != nil {
		t.Fatal(err)
	}
	again, err := world.RunsDeleteDataMany(ctx, worlds.RunsDeleteDataManyInput{RunIDs: []worlds.RunID{runID}})
	if err != nil || again.Results[0].Outcome != worlds.DeleteDataAlreadyDeleted {
		t.Fatalf("second deletion = %#v err=%v", again, err)
	}
	if count := scalar[int](t, world, "SELECT count(*) FROM stream_chunks WHERE run_id = ? AND eof = 0", string(runID)); count != 0 {
		t.Fatalf("chunks left after the second deletion = %d", count)
	}
	if marker := scalar[int](t, world, "SELECT idx FROM stream_chunks WHERE name = 'left' AND eof = 1"); marker != 0 {
		t.Fatalf("end marker of the stream left behind is in row %d", marker)
	}
	kept, err := world.RunsGet(ctx, worlds.RunsGetInput{RunID: runID})
	if err != nil || kept.ExpiredAt == nil || !kept.ExpiredAt.Equal(*deleted.ExpiredAt) {
		t.Fatalf("ExpiredAt after the second deletion = %v, want %v (err=%v)", kept.ExpiredAt, deleted.ExpiredAt, err)
	}
}

// SDK: packages/world-local/src/storage/delete-data-many.test.ts > runs.deleteDataMany (world-local) > answers a retryable failure, deleting nothing, when a payload cannot be scrubbed, and a retry finishes the job
func TestSDKDeleteDataFailureIsRetryable(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	world := storageWorld(t, Config{})
	runID := startedRun(t, world)
	created := appendEvent(t, world, runID, worlds.EventTypeStepCreated, "step_001", protocol.StepCreatedData{StepName: "step//./mod//doWork", Input: []byte("777")})
	appendEvent(t, world, runID, worlds.EventTypeStepCompleted, "step_001", protocol.StepResultData{Result: []byte("888")})
	appendEvent(t, world, runID, worlds.EventTypeRunCompleted, "", protocol.RunCompletedData{Output: []byte("456")})
	slot, _ := worlds.EventSlot(created.EventID)
	doc := scalar[string](t, world, "SELECT doc FROM events WHERE run_id = ? AND seq = ?", string(runID), slot)
	setDoc := func(value string) {
		t.Helper()
		if _, err := world.db.write.ExecContext(ctx, "UPDATE events SET doc = ? WHERE run_id = ? AND seq = ?", value, string(runID), slot); err != nil {
			t.Fatal(err)
		}
	}
	// An event the deletion cannot read fails it.
	setDoc("unreadable")
	first, err := world.RunsDeleteDataMany(ctx, worlds.RunsDeleteDataManyInput{RunIDs: []worlds.RunID{runID}})
	if err != nil || len(first.Results) != 1 || first.Results[0] != (worlds.RunsDeleteDataResult{RunID: runID, Outcome: worlds.DeleteDataFailed, Code: "internal_error", Retryable: true}) || first.Summary.Failed != 1 {
		t.Fatalf("first deletion = %+v err = %v", first, err)
	}
	// One transaction: the run was not marked deleted either.
	if run, err := world.RunsGet(ctx, worlds.RunsGetInput{RunID: runID}); err != nil || run.ExpiredAt != nil || string(run.Output) != "456" {
		t.Fatalf("run after the failure = %+v err = %v", run, err)
	}
	setDoc(doc)
	retry, err := world.RunsDeleteDataMany(ctx, worlds.RunsDeleteDataManyInput{RunIDs: []worlds.RunID{runID}})
	if err != nil || len(retry.Results) != 1 || retry.Results[0] != (worlds.RunsDeleteDataResult{RunID: runID, Outcome: worlds.DeleteDataDeleted}) {
		t.Fatalf("retry = %+v err = %v", retry, err)
	}
	if steps, err := world.StepsList(ctx, worlds.StepsListInput{RunID: runID}); err != nil || steps.Data[0].Output != nil {
		t.Fatalf("steps = %+v err = %v", steps.Data, err)
	}
	if run, err := world.RunsGet(ctx, worlds.RunsGetInput{RunID: runID}); err != nil || run.Output != nil {
		t.Fatalf("run = %+v err = %v", run, err)
	}
}

// sdkOnDisk reports whether payload is in the World's database files, as
// stored or as a prefix of its base64 encoding.
func sdkOnDisk(t *testing.T, dir string, payload []byte) bool {
	t.Helper()
	encoded := base64.StdEncoding.EncodeToString(payload)
	needles := [][]byte{payload, []byte(encoded[:min(64, len(encoded))])}
	for _, file := range []string{"world.db", "world.db-wal"} {
		contents, err := os.ReadFile(filepath.Join(dir, file))
		if err != nil && !os.IsNotExist(err) {
			t.Fatal(err)
		}
		for _, needle := range needles {
			if bytes.Contains(contents, needle) {
				return true
			}
		}
	}
	return false
}

// SDK: packages/world-local/src/storage/run-retention.test.ts > run retention (world-local) > $retention: '0' > leaves no trace of the payloads in the database files
func TestSDKZeroRetentionLeavesNoTraceOnDisk(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	dir := t.TempDir()
	world := storageWorld(t, Config{DataDir: dir})
	marker := []byte(strings.Repeat("purge-marker-", 40))
	runID := worlds.NewRunID()
	if _, err := world.EventsCreateRun(ctx, worlds.EventsCreateRunInput{RunID: runID, WorkflowName: "retention-workflow", DeploymentID: "dpl_test", Input: marker, Attributes: map[string]string{worlds.RetentionAttribute: "0"}, AllowReservedAttributes: true}); err != nil {
		t.Fatal(err)
	}
	appendEvent(t, world, runID, worlds.EventTypeRunStarted, "", nil)
	appendEvent(t, world, runID, worlds.EventTypeRunCompleted, "", protocol.RunCompletedData{Output: []byte("456")})
	if sdkOnDisk(t, dir, marker) {
		t.Fatal("the run's input is still in the database files")
	}
}

// SDK: packages/world-local/src/storage/run-retention.test.ts > run retention (world-local) > $retention: '0', a step that finishes after the run ended > scrubs a step_completed that lands after the run was cancelled
// SDK: packages/world-local/src/storage/run-retention.test.ts > run retention (world-local) > $retention: '0', a step that finishes after the run ended > scrubs a step_failed that lands after the run ended
// SDK: packages/world-local/src/storage/run-retention.test.ts > run retention (world-local) > $retention: '0', a step that finishes after the run ended > scrubs a step_retrying that lands after the run ended
// SDK: packages/world-local/src/storage/run-retention.test.ts > run retention (world-local) > $retention: '0', a step that finishes after the run ended > leaves no payload whichever write commits first (${order})
// SDK: packages/world-local/src/storage/run-retention.test.ts > run retention (world-local) > $retention: '0', a step that finishes after the run ended > still scrubs when both writes are in flight at once
//
// The conformance suite checks what a World answers for these runs. Here the
// late step's payloads are looked for in the database files themselves, the
// WAL included.
func TestSDKLateStepPayloadsLeaveNoTraceOnDisk(t *testing.T) {
	t.Parallel()
	input := []byte(strings.Repeat("late-step-input-", 40))
	result := append(bytes.Clone(input), []byte(strings.Repeat("late-step-result-", 40))...)
	stepError := []byte(strings.Repeat("late-step-error-", 40))
	setup := func(t *testing.T) (*World, string, worlds.RunID) {
		t.Helper()
		dir := t.TempDir()
		world := storageWorld(t, Config{DataDir: dir})
		runID := worlds.NewRunID()
		if _, err := world.EventsCreateRun(context.Background(), worlds.EventsCreateRunInput{RunID: runID, WorkflowName: "retention-workflow", Input: []byte("123"), Attributes: map[string]string{worlds.RetentionAttribute: "0"}, AllowReservedAttributes: true}); err != nil {
			t.Fatal(err)
		}
		appendEvent(t, world, runID, worlds.EventTypeRunStarted, "", nil)
		data, _ := protocol.Marshal(protocol.StepCreatedData{StepName: "step//./mod//slowWork", Input: input})
		appendEvent(t, world, runID, worlds.EventTypeStepCreated, "step_late", data)
		appendEvent(t, world, runID, worlds.EventTypeStepStarted, "step_late", nil)
		return world, dir, runID
	}
	cancel := func(world *World, runID worlds.RunID) error {
		_, err := world.EventsCreate(context.Background(), worlds.EventsCreateInput{RunID: runID, Event: worlds.EventsCreateRequest{EventType: worlds.EventTypeRunCancelled}})
		return err
	}
	settle := func(world *World, runID worlds.RunID, eventType worlds.EventType, payload protocol.StepResultData) error {
		data, _ := protocol.Marshal(payload)
		_, err := world.EventsCreate(context.Background(), worlds.EventsCreateInput{RunID: runID, Event: worlds.EventsCreateRequest{EventType: eventType, CorrelationID: "step_late", Data: data}})
		return err
	}
	absent := func(t *testing.T, dir string, payloads ...[]byte) {
		t.Helper()
		for _, payload := range payloads {
			if sdkOnDisk(t, dir, payload) {
				t.Fatalf("%.32s... is in the database files", payload)
			}
		}
	}
	for _, late := range []struct {
		eventType worlds.EventType
		payload   protocol.StepResultData
		absent    [][]byte
	}{
		{worlds.EventTypeStepCompleted, protocol.StepResultData{Result: result}, [][]byte{result, input}},
		{worlds.EventTypeStepFailed, protocol.StepResultData{Error: stepError}, [][]byte{stepError}},
		{worlds.EventTypeStepRetrying, protocol.StepResultData{Error: stepError}, [][]byte{stepError}},
	} {
		t.Run(string(late.eventType)+" after a cancel", func(t *testing.T) {
			world, dir, runID := setup(t)
			if err := cancel(world, runID); err != nil {
				t.Fatal(err)
			}
			if err := settle(world, runID, late.eventType, late.payload); err != nil {
				t.Fatal(err)
			}
			absent(t, dir, late.absent...)
		})
	}
	for _, order := range []string{"cancel first", "step first"} {
		t.Run(order, func(t *testing.T) {
			world, dir, runID := setup(t)
			steps := []func() error{
				func() error { return cancel(world, runID) },
				func() error {
					return settle(world, runID, worlds.EventTypeStepCompleted, protocol.StepResultData{Result: result})
				},
			}
			if order == "step first" {
				steps[0], steps[1] = steps[1], steps[0]
			}
			for _, step := range steps {
				if err := step(); err != nil {
					t.Fatal(err)
				}
			}
			absent(t, dir, result)
		})
	}
	t.Run("both in flight", func(t *testing.T) {
		world, dir, runID := setup(t)
		var cancelErr, settleErr error
		var group sync.WaitGroup
		group.Go(func() { cancelErr = cancel(world, runID) })
		group.Go(func() {
			settleErr = settle(world, runID, worlds.EventTypeStepCompleted, protocol.StepResultData{Result: result})
		})
		group.Wait()
		if cancelErr != nil || settleErr != nil {
			t.Fatal(cancelErr, settleErr)
		}
		absent(t, dir, result)
	})
}

// SDK: packages/world-local/src/storage/run-retention.test.ts > run retention (world-local) > values this World does not implement > keeps the data for a run that already carries an expiredAt
func TestSDKRetentionKeepsARunsExpiredAt(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	world := storageWorld(t, Config{})
	runID := worlds.NewRunID()
	if _, err := world.EventsCreateRun(ctx, worlds.EventsCreateRunInput{RunID: runID, WorkflowName: "retention-workflow", Input: []byte("123")}); err != nil {
		t.Fatal(err)
	}
	appendEvent(t, world, runID, worlds.EventTypeRunStarted, "", nil)
	appendEvent(t, world, runID, worlds.EventTypeStepCreated, "step_001", protocol.StepCreatedData{StepName: "step//./mod//doWork", Input: []byte("777")})
	appendEvent(t, world, runID, worlds.EventTypeStepCompleted, "step_001", protocol.StepResultData{Result: []byte("888")})
	// A deadline is not a request to delete the data now.
	deadline := time.Now().Add(24 * time.Hour).UTC().Truncate(time.Millisecond)
	if err := world.write(ctx, func(s *store) error {
		record, err := s.getRun(runID)
		if err != nil {
			return err
		}
		record.ExpiredAt = &deadline
		return s.putRun(record)
	}); err != nil {
		t.Fatal(err)
	}
	appendEvent(t, world, runID, worlds.EventTypeRunCompleted, "", protocol.RunCompletedData{Output: []byte("456")})
	run, err := world.RunsGet(ctx, worlds.RunsGetInput{RunID: runID})
	if err != nil || run.ExpiredAt == nil || !run.ExpiredAt.Equal(deadline) || string(run.Input) != "123" || string(run.Output) != "456" {
		t.Fatalf("run = %+v err = %v", run, err)
	}
	if steps, err := world.StepsList(ctx, worlds.StepsListInput{RunID: runID}); err != nil || string(steps.Data[0].Output) != "888" {
		t.Fatalf("steps = %+v err = %v", steps.Data, err)
	}
}

func TestListsPageStablyWithEqualTimestamps(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx := context.Background()
		world := callWorld(t)
		// Minted in the bubble, whose clock the World checks it against.
		runID := worlds.NewRunID()
		if _, err := world.EventsCreateRun(ctx, worlds.EventsCreateRunInput{RunID: runID, WorkflowName: "w"}); err != nil {
			t.Fatal(err)
		}
		for i := range 20 {
			if _, err := world.EventsCreate(ctx, worlds.EventsCreateInput{RunID: runID, Event: worlds.EventsCreateRequest{EventType: worlds.EventTypeStepCreated, CorrelationID: fmt.Sprintf("step_%02d", i), Data: marshalData(protocol.StepCreatedData{StepName: "s"})}}); err != nil {
				t.Fatal(err)
			}
		}
		seen := map[worlds.StepID]bool{}
		pagination := worlds.PaginationOptions{Limit: 5}
		for {
			page, err := world.StepsList(ctx, worlds.StepsListInput{RunID: runID, Pagination: pagination})
			if err != nil {
				t.Fatal(err)
			}
			for _, step := range page.Data {
				seen[step.StepID] = true
			}
			if !page.HasMore {
				break
			}
			pagination.Cursor = page.Cursor
		}
		if len(seen) != 20 {
			t.Fatalf("paged %d distinct steps, want 20", len(seen))
		}
	})
}

// TestEventsListCursor checks an events page's cursor is "key:" and its last
// event's ID, and that a bare event ID and a "<time>|<event ID>" cursor name
// the same position. A cursor that names no event starts from the first.
func TestEventsListCursor(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	world := storageWorld(t, Config{})
	runID := startedRun(t, world)
	appendEvent(t, world, runID, worlds.EventTypeWaitCreated, "wait_a", waitData)
	first, err := world.EventsList(ctx, worlds.EventsListInput{RunID: runID, Pagination: worlds.PaginationOptions{Limit: 1}})
	if err != nil || len(first.Data) != 1 || !first.HasMore {
		t.Fatalf("first page = %#v err=%v", first, err)
	}
	id := string(worlds.EventIDForSlot(1))
	if first.Cursor != "key:"+id {
		t.Fatalf("cursor = %q, want key:%s", first.Cursor, id)
	}
	for _, cursor := range []string{first.Cursor, id, "2026-01-02T03:04:05.006Z|" + id} {
		page, err := world.EventsList(ctx, worlds.EventsListInput{RunID: runID, Pagination: worlds.PaginationOptions{Limit: 1, Cursor: cursor}})
		if err != nil || len(page.Data) != 1 || page.Data[0].EventID != worlds.EventIDForSlot(2) {
			t.Fatalf("page after %q = %#v err=%v", cursor, page, err)
		}
		correlated, err := world.EventsListByCorrelationID(ctx, worlds.EventsListByCorrelationIDInput{RunID: runID, CorrelationID: "wait_a", Pagination: worlds.PaginationOptions{Cursor: cursor}})
		if err != nil || len(correlated.Data) != 1 || correlated.Cursor != "key:"+string(worlds.EventIDForSlot(3)) {
			t.Fatalf("correlated page after %q = %#v err=%v", cursor, correlated, err)
		}
	}
	restarted, err := world.EventsList(ctx, worlds.EventsListInput{RunID: runID, Pagination: worlds.PaginationOptions{Limit: 1, Cursor: "not-a-cursor"}})
	if err != nil || len(restarted.Data) != 1 || restarted.Data[0].EventID != worlds.EventIDForSlot(1) {
		t.Fatalf("page after an invalid cursor = %#v err=%v", restarted, err)
	}
	// A write's SinceCursor takes a page's cursor too.
	since, err := world.EventsCreate(ctx, worlds.EventsCreateInput{RunID: runID, Event: worlds.EventsCreateRequest{EventType: worlds.EventTypeWaitCreated, CorrelationID: "wait_b", Data: waitData}, SinceCursor: "key:" + string(worlds.EventIDForSlot(2))})
	if err != nil || len(since.Events) != 1 || since.Events[0].CorrelationID != "wait_a" {
		t.Fatalf("SinceCursor delta = %#v err=%v", since.Events, err)
	}
}

// TestUnsafeIDsAreRefused checks an ID holding ".", "/", "\", or a NUL byte
// is refused wherever a caller supplies one.
func TestUnsafeIDsAreRefused(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	world := storageWorld(t, Config{})
	runID := startedRun(t, world)
	calls := map[string]func() error{
		"create run": func() error {
			_, err := world.EventsCreateRun(ctx, worlds.EventsCreateRunInput{RunID: "wrun_a.b", WorkflowName: "storage"})
			return err
		},
		"append to run": func() error {
			_, err := world.EventsCreate(ctx, worlds.EventsCreateInput{RunID: "wrun/a", Event: worlds.EventsCreateRequest{EventType: worlds.EventTypeRunStarted}})
			return err
		},
		"append correlation": func() error {
			_, err := world.EventsCreate(ctx, worlds.EventsCreateInput{RunID: runID, Event: worlds.EventsCreateRequest{EventType: worlds.EventTypeWaitCreated, CorrelationID: `wait\a`, Data: waitData}})
			return err
		},
		"create hook": func() error {
			_, err := claimToken(world, runID, "hook.a", "token", protocol.HookCreatedData{}, worlds.EventsCreateInput{})
			return err
		},
		"batch correlation": func() error {
			_, err := world.EventsCreateBatch(ctx, worlds.EventsCreateBatchInput{RunID: runID, Events: []worlds.EventsCreateRequest{{EventType: worlds.EventTypeWaitCreated, CorrelationID: "wait\x00a", Data: waitData}}})
			return err
		},
		"get run": func() error {
			_, err := world.RunsGet(ctx, worlds.RunsGetInput{RunID: "../wrun"})
			return err
		},
		"get step": func() error {
			_, err := world.StepsGet(ctx, worlds.StepsGetInput{RunID: runID, StepID: "step/a"})
			return err
		},
		"list steps": func() error {
			_, err := world.StepsList(ctx, worlds.StepsListInput{RunID: "wrun.a"})
			return err
		},
		"get hook": func() error {
			_, err := world.HooksGet(ctx, worlds.HooksGetInput{HookID: "hook/a"})
			return err
		},
		"get event": func() error {
			_, err := world.EventsGet(ctx, worlds.EventsGetInput{RunID: runID, EventID: "evnt.1"})
			return err
		},
		"list events": func() error {
			_, err := world.EventsList(ctx, worlds.EventsListInput{RunID: "wrun.a"})
			return err
		},
		"list correlated events": func() error {
			_, err := world.EventsListByCorrelationID(ctx, worlds.EventsListByCorrelationIDInput{RunID: runID, CorrelationID: "a.b"})
			return err
		},
	}
	for name, call := range calls {
		if err := call(); !errors.Is(err, worlds.ErrEventInvalid) {
			t.Errorf("%s = %v, want ErrEventInvalid", name, err)
		}
	}
	if page, err := world.EventsList(ctx, worlds.EventsListInput{RunID: runID}); err != nil || len(page.Data) != 2 {
		t.Fatalf("refused writes left %d events err=%v", len(page.Data), err)
	}
}

// TestTimesAreMilliseconds checks the World records times to the
// millisecond, its own clock's and an in-band write's OccurredAt.
func TestTimesAreMilliseconds(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	world := storageWorld(t, Config{})
	runID := startedRun(t, world)
	whole := func(name string, at time.Time) {
		t.Helper()
		if at.IsZero() || !at.Equal(at.Truncate(time.Millisecond)) {
			t.Fatalf("%s = %s, want a whole millisecond", name, at.Format(time.RFC3339Nano))
		}
	}
	run, err := world.RunsGet(ctx, worlds.RunsGetInput{RunID: runID})
	if err != nil {
		t.Fatal(err)
	}
	whole("run CreatedAt", run.CreatedAt)
	whole("run StartedAt", *run.StartedAt)
	occurred := time.Now().Add(-time.Minute).UTC().Truncate(time.Millisecond)
	one := 1
	written, err := world.EventsCreate(ctx, worlds.EventsCreateInput{RunID: runID, Event: worlds.EventsCreateRequest{EventType: worlds.EventTypeStepCreated, CorrelationID: "step_a", Data: marshalData(protocol.StepCreatedData{StepName: "a"}), OccurredAt: occurred.Add(400 * time.Microsecond)}, InBand: true, ExpectedSeqInBand: new(one)})
	if err != nil || !written.CreatedAt.Equal(occurred) {
		t.Fatalf("in-band CreatedAt = %v err=%v, want %v", written.CreatedAt, err, occurred)
	}
	step, err := world.StepsGet(ctx, worlds.StepsGetInput{RunID: runID, StepID: "step_a"})
	if err != nil || !step.CreatedAt.Equal(occurred) {
		t.Fatalf("step CreatedAt = %v err=%v, want %v", step.CreatedAt, err, occurred)
	}
	steps, err := world.StepsList(ctx, worlds.StepsListInput{RunID: runID})
	if err != nil || steps.Cursor != occurred.Format("2006-01-02T15:04:05.000Z")+"|step_a" {
		t.Fatalf("steps cursor = %q err=%v", steps.Cursor, err)
	}
}

// TestForceClaimedDeliveryNamesTheTokensOwner checks a delivery to a hook
// whose token was taken by force is redirected to the hook that holds the
// token now, with the token, however many times it was taken since.
func TestForceClaimedDeliveryNamesTheTokensOwner(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	world := storageWorld(t, Config{})
	first, second, third := startedRun(t, world), startedRun(t, world), startedRun(t, world)
	if _, err := claimToken(world, first, "hook_first", "shared-token", protocol.HookCreatedData{}, worlds.EventsCreateInput{}); err != nil {
		t.Fatal(err)
	}
	if _, err := claimToken(world, second, "hook_second", "shared-token", protocol.HookCreatedData{Force: true}, worlds.EventsCreateInput{}); err != nil {
		t.Fatal(err)
	}
	deliver := func(runID worlds.RunID, hookID string) error {
		data, _ := protocol.Marshal(protocol.HookReceivedData{Payload: []byte("payload"), WorkflowName: "storage", Token: "shared-token"})
		_, err := world.EventsCreate(ctx, worlds.EventsCreateInput{RunID: runID, Event: worlds.EventsCreateRequest{EventType: worlds.EventTypeHookReceived, CorrelationID: hookID, Data: data}})
		return err
	}
	redirect, ok := errors.AsType[*worlds.HookForceClaimedError](deliver(first, "hook_first"))
	if !ok || redirect.Token != "shared-token" || redirect.RunID != second || redirect.HookID != "hook_second" {
		t.Fatalf("delivery to the first hook = %#v", redirect)
	}
	if _, err := claimToken(world, third, "hook_third", "shared-token", protocol.HookCreatedData{Force: true}, worlds.EventsCreateInput{}); err != nil {
		t.Fatal(err)
	}
	for runID, hookID := range map[worlds.RunID]string{first: "hook_first", second: "hook_second"} {
		redirect, ok := errors.AsType[*worlds.HookForceClaimedError](deliver(runID, hookID))
		if !ok || redirect.Token != "shared-token" || redirect.RunID != third || redirect.HookID != "hook_third" {
			t.Fatalf("delivery to %s = %#v, want a redirect to the third hook", hookID, redirect)
		}
	}
	// Once the token is free, the redirect names the hook that took it.
	appendEvent(t, world, third, worlds.EventTypeHookDisposed, "hook_third", nil)
	redirect, ok = errors.AsType[*worlds.HookForceClaimedError](deliver(first, "hook_first"))
	if !ok || redirect.Token != "shared-token" || redirect.RunID != second || redirect.HookID != "hook_second" {
		t.Fatalf("delivery after the token was released = %#v", redirect)
	}
}

// TestTokenKeepsItsRetentionFromTheClaim checks a token's row holds its
// hook's retention from the claim on, and that the token is held while its
// run is unfinished whatever the retention, then until the retention ends.
func TestTokenKeepsItsRetentionFromTheClaim(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		ctx := context.Background()
		world := storageWorld(t, Config{})
		retained, lapsed, other := startedRun(t, world), startedRun(t, world), startedRun(t, world)
		until := time.Now().Add(time.Hour).UTC().Truncate(time.Millisecond)
		if _, err := claimToken(world, retained, "hook_retained", "retained-token", protocol.HookCreatedData{TokenRetentionUntil: new(protocol.Timestamp(until.UnixMilli()))}, worlds.EventsCreateInput{}); err != nil {
			t.Fatal(err)
		}
		if stored := scalar[int64](t, world, "SELECT retention_until FROM hook_tokens WHERE token = 'retained-token'"); stored != until.UnixMilli() {
			t.Fatalf("retention_until = %d, want %d", stored, until.UnixMilli())
		}
		// A retention that passes while the run is unfinished releases nothing.
		soon := time.Now().Add(20 * time.Millisecond).UTC()
		if _, err := claimToken(world, lapsed, "hook_lapsed", "lapsed-token", protocol.HookCreatedData{TokenRetentionUntil: new(protocol.Timestamp(soon.UnixMilli()))}, worlds.EventsCreateInput{}); err != nil {
			t.Fatal(err)
		}
		time.Sleep(40 * time.Millisecond)
		conflict, err := claimToken(world, other, "hook_other_a", "lapsed-token", protocol.HookCreatedData{}, worlds.EventsCreateInput{})
		if err != nil || conflict.EventType != worlds.EventTypeHookConflict {
			t.Fatalf("claim of an unfinished run's token = %#v err=%v", conflict, err)
		}
		if hook, err := world.HooksGetByToken(ctx, worlds.HooksGetByTokenInput{Token: "lapsed-token"}); err != nil || hook.HookID != "hook_lapsed" {
			t.Fatalf("unfinished run's hook by token = %#v err=%v", hook, err)
		}
		// A start hook's token row holds its retention too.
		started := worlds.NewRunID()
		if _, err := world.EventsCreateRun(ctx, worlds.EventsCreateRunInput{RunID: started, WorkflowName: "storage", StartHook: &worlds.StartHook{Token: "start-token", TokenRetentionUntil: &until}}); err != nil {
			t.Fatal(err)
		}
		if stored := scalar[int64](t, world, "SELECT retention_until FROM hook_tokens WHERE token = 'start-token'"); stored != until.UnixMilli() {
			t.Fatalf("start hook retention_until = %d, want %d", stored, until.UnixMilli())
		}
		// Once the runs finish, a lapsed token is free and a retained one held.
		appendEvent(t, world, retained, worlds.EventTypeRunCancelled, "", nil)
		appendEvent(t, world, lapsed, worlds.EventTypeRunCancelled, "", nil)
		if claimed, err := claimToken(world, other, "hook_other_b", "lapsed-token", protocol.HookCreatedData{}, worlds.EventsCreateInput{}); err != nil || claimed.EventType != worlds.EventTypeHookCreated {
			t.Fatalf("claim of a finished run's lapsed token = %#v err=%v", claimed, err)
		}
		if conflict, err := claimToken(world, other, "hook_other_c", "retained-token", protocol.HookCreatedData{}, worlds.EventsCreateInput{}); err != nil || conflict.EventType != worlds.EventTypeHookConflict {
			t.Fatalf("claim of a retained token = %#v err=%v", conflict, err)
		}
		if hook, err := world.HooksGetByToken(ctx, worlds.HooksGetByTokenInput{Token: "retained-token"}); err != nil || hook.HookID != "hook_retained" {
			t.Fatalf("retained hook by token = %#v err=%v", hook, err)
		}
	})
}

// TestNewRunsAreMintedAtTheirCapabilities checks a new run, created or
// started without its run_created, records the spec version the World's
// capabilities mint: locks.
func TestNewRunsAreMintedAtTheirCapabilities(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	world := storageWorld(t, Config{})
	if minted := worlds.MintedSpecVersion(world.Capabilities()); minted != worlds.SpecVersionLocks {
		t.Fatalf("minted spec version = %d, want %d", minted, worlds.SpecVersionLocks)
	}
	created := startedRun(t, world)
	started := worlds.NewRunID()
	data, _ := protocol.Marshal(protocol.RunCreatedData{WorkflowName: "storage", DeploymentID: "storage", Input: []byte(`[]`)})
	if _, err := world.EventsCreate(ctx, worlds.EventsCreateInput{RunID: started, Event: worlds.EventsCreateRequest{EventType: worlds.EventTypeRunStarted, Data: data}}); err != nil {
		t.Fatal(err)
	}
	for _, runID := range []worlds.RunID{created, started} {
		run, err := world.RunsGet(ctx, worlds.RunsGetInput{RunID: runID})
		if err != nil || run.SpecVersion != worlds.SpecVersionLocks {
			t.Fatalf("run spec version = %d err=%v, want %d", run.SpecVersion, err, worlds.SpecVersionLocks)
		}
		first, err := world.EventsGet(ctx, worlds.EventsGetInput{RunID: runID, EventID: worlds.EventIDForSlot(1)})
		if err != nil || first.SpecVersion != worlds.SpecVersionLocks {
			t.Fatalf("run_created spec version = %d err=%v", first.SpecVersion, err)
		}
	}
}

// TestConsumedThroughIsKeptInBand checks an in-band write's ConsumedThrough,
// alone or in a batch, is stored on its event and read back, and an
// out-of-band write's is dropped.
func TestConsumedThroughIsKeptInBand(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	world := storageWorld(t, Config{})
	runID := startedRun(t, world)
	through := uint64(2)
	single := worlds.EventsCreateRequest{EventType: worlds.EventTypeWaitCreated, CorrelationID: "wait_a", Data: waitData, ConsumedThrough: &through}
	written, err := writeInBand(t, world, runID, single)
	if err != nil {
		t.Fatal(err)
	}
	outOfBand := single
	outOfBand.CorrelationID = "wait_b"
	unfenced := appendWith(t, world, runID, outOfBand)
	batch, err := world.EventsCreateBatch(ctx, worlds.EventsCreateBatchInput{RunID: runID, InBand: true, ExpectedSeqInBand: new(seqInBand(t, world, runID)), Events: []worlds.EventsCreateRequest{{EventType: worlds.EventTypeWaitCreated, CorrelationID: "wait_c", Data: waitData, ConsumedThrough: &through}}})
	if err != nil || batch.Results[0].Err != nil {
		t.Fatalf("batch = %+v err=%v", batch, err)
	}
	for eventID, want := range map[worlds.EventID]*uint64{written.EventID: &through, unfenced.EventID: nil, batch.Results[0].EventID: &through} {
		event, err := world.EventsGet(ctx, worlds.EventsGetInput{RunID: runID, EventID: eventID})
		if err != nil || (event.ConsumedThrough == nil) != (want == nil) || want != nil && *event.ConsumedThrough != *want {
			t.Fatalf("event %s ConsumedThrough = %v err=%v, want %v", eventID, event.ConsumedThrough, err, want)
		}
	}
	page, err := world.EventsList(ctx, worlds.EventsListInput{RunID: runID})
	if err != nil || page.Data[2].ConsumedThrough == nil || *page.Data[2].ConsumedThrough != through {
		t.Fatalf("listed event = %+v err=%v", page.Data[2], err)
	}
}

// TestInBandBatchStopsAtARefusedOutcome checks an in-band batch refuses
// every event after an outcome it refused, whatever its correlation ID,
// while an out-of-band batch refuses only the outcome's own.
func TestInBandBatchStopsAtARefusedOutcome(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	world := storageWorld(t, Config{})
	runID := startedRun(t, world)
	events := []worlds.EventsCreateRequest{
		{EventType: worlds.EventTypeWaitCreated, CorrelationID: "wait_before", Data: waitData},
		{EventType: worlds.EventTypeStepCompleted, CorrelationID: "step_missing", Data: marshalData(protocol.StepResultData{})},
		{EventType: worlds.EventTypeWaitCreated, CorrelationID: "wait_after", Data: waitData},
	}
	fenced, err := world.EventsCreateBatch(ctx, worlds.EventsCreateBatchInput{RunID: runID, InBand: true, ExpectedSeqInBand: new(seqInBand(t, world, runID)), Events: events})
	if err != nil || fenced.Results[0].Err != nil || fenced.Results[1].Err == nil || !errors.Is(fenced.Results[2].Err, worlds.ErrStepNotStartable) || fenced.Allocated != 1 {
		t.Fatalf("in-band batch = %+v err=%v", fenced, err)
	}
	for index := range events {
		events[index].CorrelationID += "_unfenced"
	}
	unfenced, err := world.EventsCreateBatch(ctx, worlds.EventsCreateBatchInput{RunID: runID, Events: events})
	if err != nil || unfenced.Results[1].Err == nil || unfenced.Results[2].Err != nil || unfenced.Allocated != 0 {
		t.Fatalf("out-of-band batch = %+v err=%v", unfenced, err)
	}
}

// writeInBand writes event to the run in band, fenced at the run's current
// in-band position.
func writeInBand(t *testing.T, world *World, runID worlds.RunID, event worlds.EventsCreateRequest) (worlds.EventResult, error) {
	t.Helper()
	return world.EventsCreate(context.Background(), worlds.EventsCreateInput{RunID: runID, Event: event, InBand: true, ExpectedSeqInBand: new(seqInBand(t, world, runID))})
}

// appendWith writes event to the run out of band.
func appendWith(t *testing.T, world *World, runID worlds.RunID, event worlds.EventsCreateRequest) worlds.EventResult {
	t.Helper()
	result, err := world.EventsCreate(context.Background(), worlds.EventsCreateInput{RunID: runID, Event: event})
	if err != nil {
		t.Fatalf("%s %s: %v", event.EventType, event.CorrelationID, err)
	}
	return result
}

// seqInBand returns the run's current in-band position.
func seqInBand(t *testing.T, world *World, runID worlds.RunID) int {
	t.Helper()
	page, err := world.EventsList(context.Background(), worlds.EventsListInput{RunID: runID, Pagination: worlds.PaginationOptions{Limit: 1}})
	if err != nil {
		t.Fatal(err)
	}
	return page.Snapshot.SeqInBand
}

// callEvent returns an event of eventType whose Data is value.
func callEvent(t *testing.T, eventType worlds.EventType, correlationID string, value any) worlds.EventsCreateRequest {
	t.Helper()
	return worlds.EventsCreateRequest{EventType: eventType, CorrelationID: correlationID, Data: marshalData(value)}
}

func TestEventsReportTheRunsEventCeiling(t *testing.T) {
	for _, test := range []struct {
		env  string
		want int
	}{{"", worlds.DefaultMaxEventsPerRun}, {"100", 100}, {"none", worlds.DefaultMaxEventsPerRun}, {"0", worlds.DefaultMaxEventsPerRun}} {
		t.Setenv("WORKFLOW_MAX_EVENTS", test.env)
		world := storageWorld(t, Config{})
		runID := worlds.NewRunID()
		created, err := world.EventsCreateRun(context.Background(), worlds.EventsCreateRunInput{RunID: runID, WorkflowName: "storage"})
		if err != nil || created.MaxEvents == nil || *created.MaxEvents != test.want {
			t.Fatalf("WORKFLOW_MAX_EVENTS %q: run_created = %+v err = %v, want MaxEvents %d", test.env, created, err, test.want)
		}
		if started := appendEvent(t, world, runID, worlds.EventTypeRunStarted, "", nil); started.MaxEvents == nil || *started.MaxEvents != test.want {
			t.Fatalf("WORKFLOW_MAX_EVENTS %q: run_started MaxEvents = %v, want %d", test.env, started.MaxEvents, test.want)
		}
		page, err := world.EventsList(context.Background(), worlds.EventsListInput{RunID: runID})
		if err != nil || page.MaxEvents == nil || *page.MaxEvents != test.want {
			t.Fatalf("WORKFLOW_MAX_EVENTS %q: page MaxEvents = %v err = %v, want %d", test.env, page.MaxEvents, err, test.want)
		}
		missing, err := world.EventsList(context.Background(), worlds.EventsListInput{RunID: worlds.NewRunID()})
		if err != nil || missing.MaxEvents != nil {
			t.Fatalf("missing run's page MaxEvents = %v err = %v, want none", missing.MaxEvents, err)
		}
	}
}

func TestSinceCursorPastTheLogDoesNotPanic(t *testing.T) {
	ctx := context.Background()
	world := callWorld(t)
	runID := runCursors
	if _, err := world.EventsCreateRun(ctx, worlds.EventsCreateRunInput{RunID: runID, WorkflowName: "w"}); err != nil {
		t.Fatal(err)
	}
	if _, err := world.EventsCreate(ctx, worlds.EventsCreateInput{RunID: runID, Event: worlds.EventsCreateRequest{EventType: worlds.EventTypeRunStarted}, SinceCursor: string(worlds.EventIDForSlot(50))}); err != nil {
		t.Fatal(err)
	}
}

func TestEventsByCorrelationIDHonourDescendingOrder(t *testing.T) {
	ctx := context.Background()
	world := callWorld(t)
	runID := runCorrelation
	if _, err := world.EventsCreateRun(ctx, worlds.EventsCreateRunInput{RunID: runID, WorkflowName: "w"}); err != nil {
		t.Fatal(err)
	}
	for _, event := range []worlds.EventsCreateRequest{
		{EventType: worlds.EventTypeRunStarted},
		{EventType: worlds.EventTypeStepCreated, CorrelationID: "step_a", Data: marshalData(protocol.StepCreatedData{StepName: "a"})},
		{EventType: worlds.EventTypeStepStarted, CorrelationID: "step_a"},
		{EventType: worlds.EventTypeStepCompleted, CorrelationID: "step_a"},
	} {
		if _, err := world.EventsCreate(ctx, worlds.EventsCreateInput{RunID: runID, Event: event}); err != nil {
			t.Fatal(err)
		}
	}
	input := worlds.EventsListByCorrelationIDInput{RunID: runID, CorrelationID: "step_a", Pagination: worlds.PaginationOptions{Limit: 2, SortOrder: worlds.SortOrderDescending}}
	first, err := world.EventsListByCorrelationID(ctx, input)
	if err != nil || len(first.Data) != 2 || first.Data[0].EventType != worlds.EventTypeStepCompleted || !first.HasMore {
		t.Fatalf("first page = %#v err=%v", first, err)
	}
	input.Pagination.Cursor = first.Cursor
	next, err := world.EventsListByCorrelationID(ctx, input)
	if err != nil || len(next.Data) != 1 || next.Data[0].EventType != worlds.EventTypeStepCreated || next.HasMore {
		t.Fatalf("second page = %#v err=%v", next, err)
	}
}

func TestRolledBackBatchKeepsAPurgedRunsStreams(t *testing.T) {
	ctx := context.Background()
	world := callWorld(t)
	runID := runRollback
	if _, err := world.EventsCreateRun(ctx, worlds.EventsCreateRunInput{RunID: runID, WorkflowName: "wf", Attributes: map[string]string{worlds.RetentionAttribute: worlds.RetainNone.String()}, AllowReservedAttributes: true}); err != nil {
		t.Fatal(err)
	}
	if err := world.StreamsWrite(ctx, worlds.StreamsWriteInput{RunID: runID, Name: "out", Chunk: []byte("chunk")}); err != nil {
		t.Fatal(err)
	}
	// The batch finishes the run, which purges its data, then fails.
	_, err := world.EventsCreateBatch(ctx, worlds.EventsCreateBatchInput{RunID: runID, Events: []worlds.EventsCreateRequest{{EventType: worlds.EventTypeRunCancelled}, {EventType: worlds.EventTypeRunCreated}}})
	if !errors.Is(err, worlds.ErrEventInvalid) {
		t.Fatalf("batch error = %v", err)
	}
	chunks, err := world.StreamsGetChunks(ctx, worlds.StreamsGetChunksInput{RunID: runID, Name: "out"})
	if err != nil || len(chunks.Data) != 1 || chunks.Done {
		t.Fatalf("stream after a rolled-back batch = %+v, %v", chunks, err)
	}
}

func TestInBandWritesKeepConsumedThrough(t *testing.T) {
	ctx := context.Background()
	world := callWorld(t)
	runID := worlds.NewRunID()
	if _, err := world.EventsCreateRun(ctx, worlds.EventsCreateRunInput{RunID: runID, WorkflowName: "w"}); err != nil {
		t.Fatal(err)
	}
	through := func(slot uint64) *uint64 { return &slot }
	count := 1
	if _, err := world.EventsCreate(ctx, worlds.EventsCreateInput{RunID: runID, Event: worlds.EventsCreateRequest{EventType: worlds.EventTypeRunStarted, ConsumedThrough: through(1)}, InBand: true, ExpectedSeqInBand: new(count)}); err != nil {
		t.Fatal(err)
	}
	count = 2
	batch, err := world.EventsCreateBatch(ctx, worlds.EventsCreateBatchInput{RunID: runID, InBand: true, ExpectedSeqInBand: new(count), Events: []worlds.EventsCreateRequest{
		{EventType: worlds.EventTypeWaitCreated, CorrelationID: "wait_a", Data: marshalData(protocol.WaitCreatedData{ResumeAt: protocol.Timestamp(time.Date(2030, time.January, 1, 0, 0, 0, 0, time.UTC).UnixMilli())}), ConsumedThrough: through(2)},
		{EventType: worlds.EventTypeWaitCreated, CorrelationID: "wait_b", Data: marshalData(protocol.WaitCreatedData{ResumeAt: protocol.Timestamp(time.Date(2030, time.January, 1, 0, 0, 0, 0, time.UTC).UnixMilli())})},
	}})
	if err != nil || batch.Allocated != 2 {
		t.Fatalf("batch = %+v, %v", batch, err)
	}
	// An out-of-band write keeps none.
	if _, err := world.EventsCreate(ctx, worlds.EventsCreateInput{RunID: runID, Event: worlds.EventsCreateRequest{EventType: worlds.EventTypeWaitCreated, CorrelationID: "wait_c", Data: marshalData(protocol.WaitCreatedData{ResumeAt: protocol.Timestamp(time.Date(2030, time.January, 1, 0, 0, 0, 0, time.UTC).UnixMilli())}), ConsumedThrough: through(4)}}); err != nil {
		t.Fatal(err)
	}
	page, err := world.EventsList(ctx, worlds.EventsListInput{RunID: runID})
	if err != nil {
		t.Fatal(err)
	}
	want := []*uint64{nil, through(1), through(2), nil, nil}
	for index, event := range page.Data {
		if got := event.ConsumedThrough; (got == nil) != (want[index] == nil) || got != nil && *got != *want[index] {
			t.Fatalf("event %d %s consumed through %v, want %v", index+1, event.EventType, got, want[index])
		}
	}
}

func TestInBandBatchRefusesEverythingBehindARefusedOutcome(t *testing.T) {
	ctx := context.Background()
	world := callWorld(t)
	runID := worlds.NewRunID()
	if _, err := world.EventsCreateRun(ctx, worlds.EventsCreateRunInput{RunID: runID, WorkflowName: "w"}); err != nil {
		t.Fatal(err)
	}
	count := 1
	if _, err := world.EventsCreate(ctx, worlds.EventsCreateInput{RunID: runID, Event: worlds.EventsCreateRequest{EventType: worlds.EventTypeRunStarted}, InBand: true, ExpectedSeqInBand: new(count)}); err != nil {
		t.Fatal(err)
	}
	events := []worlds.EventsCreateRequest{
		{EventType: worlds.EventTypeWaitCreated, CorrelationID: "wait_a", Data: marshalData(protocol.WaitCreatedData{ResumeAt: protocol.Timestamp(time.Date(2030, time.January, 1, 0, 0, 0, 0, time.UTC).UnixMilli())})},
		// A step that was never created: its outcome is refused...
		{EventType: worlds.EventTypeStepCompleted, CorrelationID: "step_missing", Data: marshalData(protocol.StepResultData{})},
		// ...and so is every item behind it, whatever its entity.
		{EventType: worlds.EventTypeStepStarted, CorrelationID: "step_next", Data: marshalData(protocol.StepStartedData{StepName: "next"})},
		{EventType: worlds.EventTypeWaitCreated, CorrelationID: "wait_b", Data: marshalData(protocol.WaitCreatedData{ResumeAt: protocol.Timestamp(time.Date(2030, time.January, 1, 0, 0, 0, 0, time.UTC).UnixMilli())})},
	}
	count = 2
	batch, err := world.EventsCreateBatch(ctx, worlds.EventsCreateBatchInput{RunID: runID, InBand: true, ExpectedSeqInBand: new(count), Events: events})
	if err != nil {
		t.Fatal(err)
	}
	if batch.Results[0].Err != nil || batch.Results[1].Err == nil || batch.Allocated != 1 {
		t.Fatalf("batch = %+v", batch)
	}
	for _, item := range batch.Results[2:] {
		if !errors.Is(item.Err, worlds.ErrStepNotStartable) {
			t.Fatalf("item behind the refused outcome = %v, want ErrStepNotStartable", item.Err)
		}
	}
	// An out-of-band batch is ordered per entity only.
	events[0].CorrelationID, events[3].CorrelationID = "wait_c", "wait_d"
	batch, err = world.EventsCreateBatch(ctx, worlds.EventsCreateBatchInput{RunID: runID, Events: []worlds.EventsCreateRequest{events[1], events[3]}})
	if err != nil || batch.Results[0].Err == nil || batch.Results[1].Err != nil {
		t.Fatalf("out-of-band batch = %+v, %v", batch, err)
	}
}

func TestRunsAreCreatedAtTheMintedSpecVersion(t *testing.T) {
	ctx := context.Background()
	world := callWorld(t)
	runID := worlds.NewRunID()
	if _, err := world.EventsCreateRun(ctx, worlds.EventsCreateRunInput{RunID: runID, WorkflowName: "w"}); err != nil {
		t.Fatal(err)
	}
	run, err := world.RunsGet(ctx, worlds.RunsGetInput{RunID: runID})
	if want := worlds.MintedSpecVersion(world.Capabilities()); err != nil || run.SpecVersion != want || want != worlds.SpecVersionLocks {
		t.Fatalf("run spec version = %d, %v, want %d", run.SpecVersion, err, worlds.SpecVersionLocks)
	}
}

// runCorrelation is a run ID minted when the tests start, as a World requires
// of a new run.
var runCorrelation = worlds.NewRunID()

// runCursors is a run ID minted when the tests start, as a World requires
// of a new run.
var runCursors = worlds.NewRunID()

// runRollback is a run ID minted when the tests start, as a World requires
// of a new run.
var runRollback = worlds.NewRunID()

// marshalData returns value, an event's data as its protocol type, as a World
// holds it. Data already encoded, or none, is returned as it is.
func marshalData(value any) []byte {
	switch value := value.(type) {
	case nil:
		return nil
	case []byte:
		return value
	}
	data, err := protocol.Marshal(value)
	if err != nil {
		panic(err)
	}
	return data
}

// TestEventDataThatIsNotCBORIsRefused checks event data the core cannot
// decode is refused as invalid, with a message naming the event.
func TestEventDataThatIsNotCBORIsRefused(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	world := storageWorld(t, Config{})
	runID := worlds.NewRunID()
	if _, err := world.EventsCreateRun(ctx, worlds.EventsCreateRunInput{RunID: runID, WorkflowName: "wf", Input: []byte("123")}); err != nil {
		t.Fatal(err)
	}
	for _, test := range []struct {
		data []byte
		want string
	}{
		{[]byte(`{"stepName":"x"}`), "workflow: event is invalid: step_created data: not valid CBOR: "},
		{[]byte{0xa0}, "workflow: event is invalid: step_created data: missing field `stepName`"},
	} {
		_, err := world.EventsCreate(ctx, worlds.EventsCreateInput{RunID: runID, Event: worlds.EventsCreateRequest{EventType: worlds.EventTypeStepCreated, CorrelationID: "step_1", Data: test.data}})
		if !errors.Is(err, worlds.ErrEventInvalid) || !strings.HasPrefix(err.Error(), test.want) {
			t.Errorf("data %q: err = %v, want %q", test.data, err, test.want)
		}
	}
	_, err := world.EventsCreateBatch(ctx, worlds.EventsCreateBatchInput{RunID: runID, Events: []worlds.EventsCreateRequest{
		{EventType: worlds.EventTypeStepCreated, CorrelationID: "step_1", Data: []byte{0xa1, 0x68, 's', 't', 'e', 'p', 'N', 'a', 'm', 'e', 0x61, 'x'}},
		{EventType: worlds.EventTypeStepCreated, CorrelationID: "step_2", Data: []byte(`{"stepName":"x"}`)},
	}})
	if want := "workflow: event is invalid: step_created data of the batch's event 1: not valid CBOR: "; !errors.Is(err, worlds.ErrEventInvalid) || !strings.HasPrefix(err.Error(), want) {
		t.Errorf("batch: err = %v, want %q", err, want)
	}
}

// SDK: packages/world-local/src/storage.test.ts > Storage > path traversal prevention (VULN-916) > rejects traversal runId on events.create: ${JSON.stringify(runId)}
// SDK: packages/world-local/src/storage.test.ts > Storage > path traversal prevention (VULN-916) > rejects traversal runId on runs.get: ${JSON.stringify(runId)}
// SDK: packages/world-local/src/storage.test.ts > Storage > path traversal prevention (VULN-916) > rejects traversal runId on steps.list: ${JSON.stringify(runId)}
// SDK: packages/world-local/src/storage.test.ts > Storage > path traversal prevention (VULN-916) > rejects traversal runId on events.list: ${JSON.stringify(runId)}
// SDK: packages/world-local/src/storage.test.ts > Storage > path traversal prevention (VULN-916) > rejects traversal stepId on steps.get
// SDK: packages/world-local/src/storage.test.ts > Storage > path traversal prevention (VULN-916) > rejects traversal correlationId on events.create
// SDK: packages/world-local/src/storage.test.ts > Storage > path traversal prevention (VULN-916) > rejects empty correlationId on step_created
// SDK: packages/world-local/src/storage.test.ts > Storage > path traversal prevention (VULN-916) > rejects empty correlationId on hook_created
// SDK: packages/world-local/src/storage.test.ts > Storage > path traversal prevention (VULN-916) > rejects empty correlationId on wait_created
// SDK: packages/world-local/src/storage.test.ts > Storage > path traversal prevention (VULN-916) > rejects traversal hookId on hooks.get
func TestSDKTraversalIDsAreRefused(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	world := storageWorld(t, Config{})
	refused := func(t *testing.T, label string, err error) {
		t.Helper()
		if !errors.Is(err, worlds.ErrEventInvalid) || !strings.Contains(err.Error(), "unsafe") {
			t.Errorf("%s = %v, want an unsafe ID refused as ErrEventInvalid", label, err)
		}
	}
	for _, id := range []worlds.RunID{"../../../package", "../runs/wrun_01ARZ3NDEKTSV4RRFFQ69G5FAV", "../nonexistent/wrun_01ARZ3NDEKTSV4RRFFQ69G5FAV", "a/b", `a\b`, ".hidden", ".locks"} {
		_, err := world.EventsCreate(ctx, worlds.EventsCreateInput{RunID: id, Event: worlds.EventsCreateRequest{EventType: worlds.EventTypeRunStarted}})
		refused(t, fmt.Sprintf("run_started of %q", id), err)
		_, err = world.RunsGet(ctx, worlds.RunsGetInput{RunID: id})
		refused(t, fmt.Sprintf("RunsGet %q", id), err)
		_, err = world.StepsList(ctx, worlds.StepsListInput{RunID: id})
		refused(t, fmt.Sprintf("StepsList %q", id), err)
		_, err = world.EventsList(ctx, worlds.EventsListInput{RunID: id})
		refused(t, fmt.Sprintf("EventsList %q", id), err)
	}
	runID := startedRun(t, world)
	_, err := world.StepsGet(ctx, worlds.StepsGetInput{RunID: runID, StepID: "../escape"})
	refused(t, "StepsGet ../escape", err)
	_, err = world.EventsCreate(ctx, worlds.EventsCreateInput{RunID: runID, Event: worlds.EventsCreateRequest{EventType: worlds.EventTypeStepStarted, CorrelationID: "../escape"}})
	refused(t, "step_started of ../escape", err)
	resumeAt, _ := protocol.Marshal(protocol.WaitCreatedData{ResumeAt: protocol.Timestamp(time.Now().Add(time.Second).UnixMilli())})
	for eventType, data := range map[worlds.EventType][]byte{
		worlds.EventTypeStepCreated: []byte(`{"stepName":"step","input":""}`),
		worlds.EventTypeHookCreated: []byte(`{"token":"tok"}`),
		worlds.EventTypeWaitCreated: resumeAt,
	} {
		_, err := world.EventsCreate(ctx, worlds.EventsCreateInput{RunID: runID, Event: worlds.EventsCreateRequest{EventType: eventType, Data: data}})
		refused(t, string(eventType)+" without a correlation ID", err)
	}
	_, err = world.HooksGet(ctx, worlds.HooksGetInput{HookID: "../escape"})
	refused(t, "HooksGet ../escape", err)
}

// sdkLargeSteps appends count step_created events whose input is size bytes.
func sdkLargeSteps(t *testing.T, world *World, runID worlds.RunID, count, size int) {
	t.Helper()
	input := []byte(strings.Repeat("1", size))
	for i := range count {
		data, _ := protocol.Marshal(protocol.StepCreatedData{StepName: "add", Input: input})
		appendEvent(t, world, runID, worlds.EventTypeStepCreated, fmt.Sprintf("step_%d", i), data)
	}
}

// SDK: packages/world-local/src/storage/events-page-bytes.test.ts > ends a page of large events early, and the cursor reaches every event
func TestSDKLargeEventPagesEndEarly(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	world := storageWorld(t, Config{})
	runID := worlds.NewRunID()
	if _, err := world.EventsCreateRun(ctx, worlds.EventsCreateRunInput{RunID: runID, WorkflowName: "wf", DeploymentID: "dep-1"}); err != nil {
		t.Fatal(err)
	}
	sdkLargeSteps(t, world, runID, 300, 64<<10)
	var pages []int
	var seen []worlds.EventID
	cursor := ""
	for {
		page, err := world.EventsList(ctx, worlds.EventsListInput{RunID: runID, Pagination: worlds.PaginationOptions{Limit: 1000, Cursor: cursor}})
		if err != nil {
			t.Fatal(err)
		}
		pages = append(pages, len(page.Data))
		for _, event := range page.Data {
			seen = append(seen, event.EventID)
		}
		if !page.HasMore {
			break
		}
		cursor = page.Cursor
	}
	unique := slices.Clone(seen)
	slices.Sort(unique)
	if len(seen) != 301 || !slices.Equal(unique, seen) || len(slices.Compact(unique)) != 301 {
		t.Fatalf("events = %d, in order and once: %v", len(seen), slices.Equal(unique, seen))
	}
	if len(pages) <= 2 || slices.Max(pages) >= 150 {
		t.Fatalf("pages = %v, want several, none of 150 events", pages)
	}
}

// SDK: packages/world-local/src/storage/events-page-bytes.test.ts > returns small events in one page, as before
func TestSDKSmallEventsListInOnePage(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	world := storageWorld(t, Config{})
	runID := worlds.NewRunID()
	if _, err := world.EventsCreateRun(ctx, worlds.EventsCreateRunInput{RunID: runID, WorkflowName: "wf", DeploymentID: "dep-1"}); err != nil {
		t.Fatal(err)
	}
	sdkLargeSteps(t, world, runID, 200, 8)
	page, err := world.EventsList(ctx, worlds.EventsListInput{RunID: runID, Pagination: worlds.PaginationOptions{Limit: 1000}})
	if err != nil || len(page.Data) != 201 || page.HasMore {
		t.Fatalf("page of %d events, more %v, err = %v", len(page.Data), page.HasMore, err)
	}
}

// TestRateCreatedReservesSlots checks a rate_created commits rate_acquired
// when its key's slot is now and rate_created with the slot when it is
// later, one interval after the slot before, and stores the key's next free
// slot.
func TestRateCreatedReservesSlots(t *testing.T) {
	t.Parallel()
	world := storageWorld(t, Config{})
	runID := startedRun(t, world)
	first, err := writeInBand(t, world, runID, rateCreated(t, "rate_a", "key", time.Hour))
	if err != nil || first.EventType != worlds.EventTypeRateAcquired {
		t.Fatalf("first call = %+v err=%v, want rate_acquired", first, err)
	}
	var acquired protocol.RateAcquiredData
	if err := protocol.Unmarshal(first.Data, &acquired); err != nil || acquired.AcquireAt == nil || timeOf(*acquired.AcquireAt).After(first.CreatedAt) || acquired.CreatedSlot != nil {
		t.Fatalf("first call data = %s err=%v", first.Data, err)
	}
	second, err := writeInBand(t, world, runID, rateCreated(t, "rate_b", "key", time.Hour))
	if err != nil || second.EventType != worlds.EventTypeRateCreated {
		t.Fatalf("second call = %+v err=%v, want rate_created", second, err)
	}
	var created protocol.RateCreatedData
	if err := protocol.Unmarshal(second.Data, &created); err != nil || created.AcquireAt == nil || created.AllowReservedKey || created.CreatorMessageID != "msg" {
		t.Fatalf("second call data = %s err=%v", second.Data, err)
	}
	if wait := timeOf(*created.AcquireAt).Sub(timeOf(*acquired.AcquireAt)); wait < time.Hour-time.Millisecond || wait > time.Hour+time.Second {
		t.Fatalf("second slot %s after the first, want an hour", wait)
	}
	tat := scalar[int64](t, world, "SELECT tat_us FROM rate_limits WHERE tag = '' AND key = 'key'")
	if want := timeOf(*created.AcquireAt).Add(time.Hour); time.UnixMicro(tat).Sub(want).Abs() > time.Millisecond {
		t.Fatalf("stored tat = %s, want %s", time.UnixMicro(tat).UTC(), want)
	}
}

// TestRateCreatedPastItsDeadlineReservesNothing checks a call whose slot
// comes after its deadline commits rate_failed and leaves the key's next
// free slot alone.
func TestRateCreatedPastItsDeadlineReservesNothing(t *testing.T) {
	t.Parallel()
	world := storageWorld(t, Config{})
	runID := startedRun(t, world)
	if _, err := writeInBand(t, world, runID, rateCreated(t, "rate_a", "key", time.Hour)); err != nil {
		t.Fatal(err)
	}
	tat := scalar[int64](t, world, "SELECT tat_us FROM rate_limits WHERE key = 'key'")
	call := rateCall("key", time.Hour)
	call.ExpiresAt = protocol.Timestamp(time.Now().Add(time.Minute).UnixMilli())
	failed, err := writeInBand(t, world, runID, callEvent(t, worlds.EventTypeRateCreated, "rate_b", call))
	if err != nil || failed.EventType != worlds.EventTypeRateFailed {
		t.Fatalf("late call = %+v err=%v, want rate_failed", failed, err)
	}
	var data protocol.RateFailedData
	if err := protocol.Unmarshal(failed.Data, &data); err != nil || data.Reason != "max_wait" || data.AcquireAt == nil {
		t.Fatalf("rate_failed data = %s err=%v", failed.Data, err)
	}
	if after := scalar[int64](t, world, "SELECT tat_us FROM rate_limits WHERE key = 'key'"); after != tat {
		t.Fatalf("tat moved from %d to %d", tat, after)
	}
}

// TestRateWritesAreRefused checks the rate writes a World refuses, and that
// a refused write reserves nothing.
func TestRateWritesAreRefused(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	world := storageWorld(t, Config{})
	runID := startedRun(t, world)
	if _, err := writeInBand(t, world, runID, rateCreated(t, "rate_taken", "key", time.Second)); err != nil {
		t.Fatal(err)
	}
	reserved := rateCall("$key", time.Second)
	unlimited := rateCall("other", time.Second)
	unlimited.Limit = 0
	finished := startedRun(t, world)
	appendEvent(t, world, finished, worlds.EventTypeRunCancelled, "", nil)
	for name, refusal := range map[string]struct {
		runID   worlds.RunID
		event   worlds.EventsCreateRequest
		inBand  bool
		matches error
	}{
		"out of band":     {runID, rateCreated(t, "rate_a", "other", time.Second), false, worlds.ErrEventInvalid},
		"reserved key":    {runID, callEvent(t, worlds.EventTypeRateCreated, "rate_b", reserved), true, worlds.ErrRateLimitCallInvalid},
		"invalid limit":   {runID, callEvent(t, worlds.EventTypeRateCreated, "rate_c", unlimited), true, worlds.ErrRateLimitCallInvalid},
		"repeated call":   {runID, rateCreated(t, "rate_taken", "other", time.Second), true, worlds.ErrEntityConflict},
		"rate_failed":     {runID, callEvent(t, worlds.EventTypeRateFailed, "rate_d", protocol.RateFailedData{Reason: "max_wait"}), true, worlds.ErrEventInvalid},
		"no created slot": {runID, callEvent(t, worlds.EventTypeRateAcquired, "rate_taken", protocol.RateAcquiredData{}), true, worlds.ErrEventInvalid},
		"finished run":    {finished, rateCreated(t, "rate_e", "other", time.Second), true, worlds.ErrEntityConflict},
	} {
		var err error
		if refusal.inBand {
			_, err = writeInBand(t, world, refusal.runID, refusal.event)
		} else {
			_, err = world.EventsCreate(ctx, worlds.EventsCreateInput{RunID: refusal.runID, Event: refusal.event})
		}
		if !errors.Is(err, refusal.matches) || !errors.Is(err, worlds.ErrEventInvalid) && !errors.Is(err, worlds.ErrEntityConflict) {
			t.Errorf("%s = %v, want %v", name, err, refusal.matches)
		}
	}
	allowed := rateCall("$key", time.Second)
	allowed.AllowReservedKey = true
	if result, err := writeInBand(t, world, runID, callEvent(t, worlds.EventTypeRateCreated, "rate_f", allowed)); err != nil || result.EventType != worlds.EventTypeRateAcquired {
		t.Fatalf("reserved key allowed = %+v err=%v", result, err)
	}
	if keys := scalar[int](t, world, "SELECT count(*) FROM rate_limits"); keys != 2 {
		t.Fatalf("%d keys reserved, want the two calls admitted", keys)
	}
}

// TestRateAcquiredTakesTheRecordedSlot checks a rate_acquired is refused
// before its call's slot and commits the recorded slot once it comes, once.
func TestRateAcquiredTakesTheRecordedSlot(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		world := storageWorld(t, Config{})
		runID := startedRun(t, world)
		if _, err := writeInBand(t, world, runID, rateCreated(t, "rate_a", "key", 300*time.Millisecond)); err != nil {
			t.Fatal(err)
		}
		waiting, err := writeInBand(t, world, runID, rateCreated(t, "rate_b", "key", 300*time.Millisecond))
		if err != nil || waiting.EventType != worlds.EventTypeRateCreated {
			t.Fatalf("waiting call = %+v err=%v", waiting, err)
		}
		slot, _ := worlds.EventSlot(waiting.EventID)
		claim := callEvent(t, worlds.EventTypeRateAcquired, "rate_b", protocol.RateAcquiredData{CreatedSlot: &slot})
		_, err = writeInBand(t, world, runID, claim)
		if early, ok := errors.AsType[*worlds.TooEarlyError](err); !ok || early.RetryAfter != time.Second {
			t.Fatalf("early claim = %v, want too early by a second", err)
		}
		wrongSlot := slot - 1
		if _, err := writeInBand(t, world, runID, callEvent(t, worlds.EventTypeRateAcquired, "rate_b", protocol.RateAcquiredData{CreatedSlot: &wrongSlot})); !errors.Is(err, worlds.ErrEntityConflict) {
			t.Fatalf("claim of another slot = %v, want ErrEntityConflict", err)
		}
		time.Sleep(350 * time.Millisecond)
		acquired, err := writeInBand(t, world, runID, claim)
		if err != nil || acquired.EventType != worlds.EventTypeRateAcquired {
			t.Fatalf("claim = %+v err=%v", acquired, err)
		}
		var created, data protocol.RateAcquiredData
		_ = protocol.Unmarshal(waiting.Data, &created)
		if err := protocol.Unmarshal(acquired.Data, &data); err != nil || data.CreatedSlot == nil || *data.CreatedSlot != slot || *data.AcquireAt != *created.AcquireAt || *data.Key != "key" {
			t.Fatalf("claim data = %s err=%v", acquired.Data, err)
		}
		if _, err := writeInBand(t, world, runID, claim); !errors.Is(err, worlds.ErrEntityConflict) {
			t.Fatalf("second claim = %v, want ErrEntityConflict", err)
		}
	})
}

// TestLateRateAcquiredReservesAgain checks a call woken past its grace is
// reserved again, with one more late wake, and what that decided committed
// in its place.
func TestLateRateAcquiredReservesAgain(t *testing.T) {
	t.Parallel()
	world := storageWorld(t, Config{})
	runID := startedRun(t, world)
	if _, err := writeInBand(t, world, runID, rateCreated(t, "rate_a", "key", time.Hour)); err != nil {
		t.Fatal(err)
	}
	waiting, err := writeInBand(t, world, runID, rateCreated(t, "rate_b", "key", time.Hour))
	if err != nil {
		t.Fatal(err)
	}
	// The slot came ten minutes ago, past its grace of a minute.
	var data protocol.RateCreatedData
	_ = protocol.Unmarshal(waiting.Data, &data)
	past := protocol.Timestamp(world.clock().Add(-10 * time.Minute).UnixMilli())
	data.AcquireAt = &past
	rewriteEvent(t, world, runID, waiting.EventID, data)
	slot, _ := worlds.EventSlot(waiting.EventID)
	again, err := writeInBand(t, world, runID, callEvent(t, worlds.EventTypeRateAcquired, "rate_b", protocol.RateAcquiredData{CreatedSlot: &slot}))
	if err != nil || again.EventType != worlds.EventTypeRateCreated {
		t.Fatalf("late claim = %+v err=%v, want rate_created", again, err)
	}
	var reserved protocol.RateCreatedData
	if err := protocol.Unmarshal(again.Data, &reserved); err != nil || reserved.LateWakes == nil || *reserved.LateWakes != 1 || reserved.CreatorMessageID != "msg" || !timeOf(*reserved.AcquireAt).After(world.clock()) {
		t.Fatalf("reserved again = %s err=%v", again.Data, err)
	}
}

// TestRateEventsInBatch checks an in-band batch decides each rate write as
// the single write does, in order, and an out-of-band batch refuses them.
func TestRateEventsInBatch(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	world := storageWorld(t, Config{})
	runID := startedRun(t, world)
	events := []worlds.EventsCreateRequest{rateCreated(t, "rate_a", "key", time.Hour), rateCreated(t, "rate_b", "key", time.Hour)}
	batch, err := world.EventsCreateBatch(ctx, worlds.EventsCreateBatchInput{RunID: runID, InBand: true, ExpectedSeqInBand: new(seqInBand(t, world, runID)), Events: events})
	if err != nil || batch.Allocated != 2 || batch.Results[0].EventType != worlds.EventTypeRateAcquired || batch.Results[1].EventType != worlds.EventTypeRateCreated {
		t.Fatalf("in-band batch = %+v err=%v", batch, err)
	}
	events = []worlds.EventsCreateRequest{rateCreated(t, "rate_c", "key", time.Hour)}
	unfenced, err := world.EventsCreateBatch(ctx, worlds.EventsCreateBatchInput{RunID: runID, Events: events})
	if err != nil || !errors.Is(unfenced.Results[0].Err, worlds.ErrEventInvalid) {
		t.Fatalf("out-of-band batch = %+v err=%v", unfenced, err)
	}
}

// rateCall returns a call of one slot per period on key, with a day to
// wait.
func rateCall(key string, period time.Duration) protocol.RateCreatedData {
	return protocol.RateCreatedData{Key: key, Limit: 1, PeriodMs: uint64(period.Milliseconds()), ExpiresAt: protocol.Timestamp(time.Now().Add(24 * time.Hour).UnixMilli()), CreatorMessageID: "msg"}
}

// rateCreated returns the rate_created of rateCall.
func rateCreated(t *testing.T, correlationID, key string, period time.Duration) worlds.EventsCreateRequest {
	t.Helper()
	return callEvent(t, worlds.EventTypeRateCreated, correlationID, rateCall(key, period))
}

// rewriteEvent replaces the Data of the run's event eventID with value.
func rewriteEvent(t *testing.T, world *World, runID worlds.RunID, eventID worlds.EventID, value any) {
	t.Helper()
	if err := world.write(context.Background(), func(s *store) error {
		event, ok, err := s.readEvent(runID, eventSlot(worlds.Event{EventID: eventID}))
		if err != nil || !ok {
			return errors.Join(err, worlds.ErrEventNotFound)
		}
		event.Data = marshalData(value)
		return s.updateEvent(event)
	}); err != nil {
		t.Fatal(err)
	}
}

func TestRateEventsInABatch(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		w := callWorld(t)
		runID := newCallRun(t, w)
		first, second, duplicate := newRateCall(nil), newRateCall(nil), newRateCall(nil)
		duplicate.CorrelationID = first.CorrelationID
		result := writeBatch(t, w, runID, first, second, duplicate)
		// Each is decided as its single write would be, in order.
		if result.Results[0].Err != nil || result.Results[0].EventType != worlds.EventTypeRateAcquired {
			t.Fatalf("first = %+v", result.Results[0])
		}
		if result.Results[1].Err != nil || result.Results[1].EventType != worlds.EventTypeRateCreated {
			t.Fatalf("second = %+v", result.Results[1])
		}
		if !errors.Is(result.Results[2].Err, worlds.ErrEntityConflict) || result.Allocated != 2 {
			t.Fatalf("duplicate = %+v, allocated %d", result.Results[2], result.Allocated)
		}
		// An out-of-band batch reserves nothing.
		out, err := w.EventsCreateBatch(context.Background(), worlds.EventsCreateBatchInput{RunID: runID, Events: []worlds.EventsCreateRequest{newRateCall(nil)}})
		if err != nil {
			t.Fatal(err)
		}
		expectRefusal(t, out.Results[0].Err, worlds.ErrEventInvalid, "(in-band)")
		// Lock writes are not batched.
		_, err = w.EventsCreateBatch(context.Background(), worlds.EventsCreateBatchInput{RunID: runID, Events: []worlds.EventsCreateRequest{newLockCall("db", 1, time.Hour)}})
		expectRefusal(t, err, worlds.ErrEventInvalid, "cannot be written in a batch")
	})
}

// lateTwice takes one call through two late wakes, each reserved again
// behind another call, and returns its run and its third rate_created.
func lateTwice(t *testing.T, w *World, expiresAt time.Time) (worlds.RunID, worlds.EventResult) {
	t.Helper()
	runID := newCallRun(t, w)
	commitCall(t, w, runID, newRateCall(nil))
	waiting := commitCall(t, w, runID, newRateCall(map[string]any{"expiresAt": protocol.Timestamp(expiresAt.UnixMilli())}))
	for _, lateWakes := range []uint32{1, 2} {
		time.Sleep(time.Until(acquireAtOf(t, waiting).Add(rateGrace(time.Minute, lateWakes-1) + time.Millisecond)))
		commitCall(t, w, runID, newRateCall(nil))
		waiting = commitCall(t, w, runID, rateAcquired(t, w, runID, waiting))
		if waiting.EventType != worlds.EventTypeRateCreated || decode[rateData](t, waiting.Data).LateWakes != lateWakes {
			t.Fatalf("wake %d committed %s %s", lateWakes, waiting.EventType, waiting.Data)
		}
	}
	return runID, waiting
}

// rateCreated returns a new rate limit call's rate_created: one per minute
// on the key openai, waiting up to 10 minutes, with fields set in its Data.
func newRateCall(fields map[string]any) worlds.EventsCreateRequest {
	data, _ := protocol.Marshal(merge(map[string]any{"key": "openai", "limit": 1, "periodMs": 60_000, "expiresAt": protocol.Timestamp(time.Now().Add(10 * time.Minute).UnixMilli()), "creatorMessageId": "msg_1"}, fields))
	return worlds.EventsCreateRequest{EventType: worlds.EventTypeRateCreated, CorrelationID: nextCall("rate"), Data: data, SpecVersion: worlds.SpecVersionRateLimits}
}

// rateAcquired returns the rate_acquired a waiting call writes once woken.
func rateAcquired(t *testing.T, w *World, runID worlds.RunID, waiting worlds.EventResult) worlds.EventsCreateRequest {
	t.Helper()
	slot := slotOf(t, waiting)
	data, _ := protocol.Marshal(protocol.RateAcquiredData{CreatedSlot: &slot})
	return worlds.EventsCreateRequest{EventType: worlds.EventTypeRateAcquired, CorrelationID: correlationOf(t, w, runID, waiting), Data: data, SpecVersion: worlds.SpecVersionRateLimits}
}

// acquireAtOf returns the slot a committed rate event records.
func acquireAtOf(t *testing.T, result worlds.EventResult) time.Time {
	t.Helper()
	data := decode[rateData](t, result.Data)
	if data.AcquireAt == nil {
		t.Fatalf("%s %s has no acquireAt", result.EventType, result.Data)
	}
	return *data.AcquireAt
}

// writeBatch writes events to the run as one in-band batch.
func writeBatch(t *testing.T, w *World, runID worlds.RunID, events ...worlds.EventsCreateRequest) worlds.EventBatchResult {
	t.Helper()
	page, err := w.EventsList(context.Background(), worlds.EventsListInput{RunID: runID})
	if err != nil {
		t.Fatal(err)
	}
	count := page.Snapshot.SeqInBand
	result, err := w.EventsCreateBatch(context.Background(), worlds.EventsCreateBatchInput{RunID: runID, InBand: true, ExpectedSeqInBand: new(count), Events: events})
	if err != nil {
		t.Fatal(err)
	}
	return result
}

// merge returns base with fields set.
func merge(base, fields map[string]any) map[string]any {
	merged := make(map[string]any, len(base)+len(fields))
	for key, value := range base {
		merged[key] = value
	}
	for key, value := range fields {
		merged[key] = value
	}
	return merged
}

// rateData is the Data of a rate_created, rate_acquired or rate_failed: the
// call a request asks for, or the one the World commits.
type rateData struct {
	Key              string     `json:"key"`
	Limit            uint64     `json:"limit"`
	PeriodMs         uint64     `json:"periodMs"`
	Burst            *uint64    `json:"burst,omitempty"`
	ExpiresAt        time.Time  `json:"expiresAt"`
	AcquireAt        *time.Time `json:"acquireAt,omitempty"`
	LateWakes        uint32     `json:"lateWakes,omitempty"`
	Reason           string     `json:"reason,omitempty"`
	CreatedSlot      *uint64    `json:"createdSlot,omitempty"`
	CreatorMessageID string     `json:"creatorMessageId,omitempty"`
}

// Ported from world-local's rate-limits.test.ts: a rate_created reserves
// its call's slot in the write and commits the decision in its place, and a
// rate_acquired is checked against the rate_created it names. The clock is
// synctest's, so it stands still between writes.

// SDK: packages/world-local/src/storage/rate-limits.test.ts > rate limits on the Local World > commits rate_acquired in place of a call whose slot is now
func TestSDKRateCreatedAcquiresANowSlot(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		w := callWorld(t)
		runID := newCallRun(t, w)
		event := commitCall(t, w, runID, newRateCall(nil))
		data := decode[rateData](t, event.Data)
		if event.EventType != worlds.EventTypeRateAcquired || data.Key != "openai" || data.Limit != 1 || data.AcquireAt.After(event.CreatedAt) {
			t.Fatalf("committed %s %s at %s", event.EventType, event.Data, event.CreatedAt)
		}
	})
}

// SDK: packages/world-local/src/storage/rate-limits.test.ts > rate limits on the Local World > commits rate_created with acquireAt for a call that has to wait
func TestSDKRateCreatedWaitsWithAcquireAt(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		w := callWorld(t)
		runID := newCallRun(t, w)
		first := commitCall(t, w, runID, newRateCall(nil))
		second := commitCall(t, w, runID, newRateCall(nil))
		if second.EventType != worlds.EventTypeRateCreated {
			t.Fatalf("committed %s, want rate_created", second.EventType)
		}
		// One per minute: exactly one interval after the first slot.
		if gap := acquireAtOf(t, second).Sub(acquireAtOf(t, first)); gap != time.Minute {
			t.Fatalf("gap = %s, want 1m", gap)
		}
		// Kept, so the creating message arms the wait's timer.
		if data := decode[rateData](t, second.Data); data.CreatorMessageID != "msg_1" {
			t.Fatalf("creatorMessageId = %q", data.CreatorMessageID)
		}
	})
}

// SDK: packages/world-local/src/storage/rate-limits.test.ts > rate limits on the Local World > commits rate_failed past the deadline, and reserves nothing
func TestSDKRateCreatedFailsPastItsDeadline(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		w := callWorld(t)
		runID := newCallRun(t, w)
		commitCall(t, w, runID, newRateCall(nil))
		failed := commitCall(t, w, runID, newRateCall(map[string]any{"expiresAt": protocol.Timestamp(time.Now().Add(30 * time.Second).UnixMilli())}))
		if failed.EventType != worlds.EventTypeRateFailed || decode[rateData](t, failed.Data).Reason != "max_wait" {
			t.Fatalf("committed %s %s", failed.EventType, failed.Data)
		}
		// Nothing was reserved: the next call gets the slot the failed one
		// would have had.
		next := commitCall(t, w, runID, newRateCall(nil))
		if !acquireAtOf(t, next).Equal(acquireAtOf(t, failed)) {
			t.Fatalf("next slot %s, failed call's %s", acquireAtOf(t, next), acquireAtOf(t, failed))
		}
	})
}

// SDK: packages/world-local/src/storage/rate-limits.test.ts > rate limits on the Local World > caps a far-future deadline at 30 days, and records the capped one
func TestSDKRateCreatedCapsAFarDeadline(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		w := callWorld(t)
		runID := newCallRun(t, w)
		event := commitCall(t, w, runID, newRateCall(map[string]any{"expiresAt": protocol.Timestamp(time.Now().Add(100 * 365 * 24 * time.Hour).UnixMilli())}))
		if expiresAt := decode[rateData](t, event.Data).ExpiresAt; !expiresAt.Equal(time.Now().Add(maxRateWait)) {
			t.Fatalf("expiresAt = %s, want 30 days from now", expiresAt)
		}
	})
}

// SDK: packages/world-local/src/storage/rate-limits.test.ts > rate limits on the Local World > shares a key across runs
func TestSDKRateKeysAreSharedAcrossRuns(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		w := callWorld(t)
		a, b := newCallRun(t, w), newCallRun(t, w)
		if event := commitCall(t, w, a, newRateCall(nil)); event.EventType != worlds.EventTypeRateAcquired {
			t.Fatalf("a committed %s", event.EventType)
		}
		if event := commitCall(t, w, b, newRateCall(nil)); event.EventType != worlds.EventTypeRateCreated {
			t.Fatalf("b committed %s", event.EventType)
		}
		// Another key is not affected.
		if event := commitCall(t, w, b, newRateCall(map[string]any{"key": "anthropic"})); event.EventType != worlds.EventTypeRateAcquired {
			t.Fatalf("another key committed %s", event.EventType)
		}
	})
}

// SDK: packages/world-local/src/storage/rate-limits.test.ts > rate limits on the Local World > records a call made early but granted late at its slot, not at its occurredAt
func TestSDKRateCreatedGrantedLateRecordsItsSlot(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		w := callWorld(t)
		call := map[string]any{"key": "late", "limit": 10, "periodMs": 1000}
		interval := 100 * time.Millisecond
		a, b := newCallRun(t, w), newCallRun(t, w)
		first := commitCall(t, w, a, newRateCall(call))
		// b's orchestrator makes its call a moment later, its occurredAt and
		// the event's createdAt, but the write reaches the World only once
		// the key's next slot has passed.
		occurredAt := time.Now().Add(time.Millisecond)
		time.Sleep(time.Until(acquireAtOf(t, first).Add(interval)))
		created := newRateCall(call)
		created.OccurredAt = occurredAt
		second := commitCall(t, w, b, created)
		if second.EventType != worlds.EventTypeRateAcquired {
			t.Fatalf("committed %s", second.EventType)
		}
		// Its slot is one interval after the first call's, not its createdAt.
		if gap := acquireAtOf(t, second).Sub(acquireAtOf(t, first)); gap < interval {
			t.Fatalf("gap = %s, want at least %s", gap, interval)
		}
	})
}

// SDK: packages/world-local/src/storage/rate-limits.test.ts > rate limits on the Local World > accepts rate_acquired once, after acquireAt, for its own rate_created
func TestSDKRateAcquiredOnceAfterItsSlot(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		w := callWorld(t)
		runID := newCallRun(t, w)
		commitCall(t, w, runID, newRateCall(nil))
		waiting := commitCall(t, w, runID, newRateCall(nil))
		acquired := rateAcquired(t, w, runID, waiting)

		_, err := writeCall(w, runID, acquired)
		if _, ok := errors.AsType[*worlds.TooEarlyError](err); !ok {
			t.Fatalf("early claim = %v, want a *TooEarlyError", err)
		}
		other := acquired
		other.CorrelationID = "rate_other"
		_, err = writeCall(w, runID, other)
		expectRefusal(t, err, worlds.ErrEntityConflict, "does not hold")
		_, err = writeCall(w, runID, withCallData(t, acquired, map[string]any{"createdSlot": 1}))
		expectRefusal(t, err, worlds.ErrEntityConflict, "does not hold")

		time.Sleep(time.Until(acquireAtOf(t, waiting)))
		done := commitCall(t, w, runID, acquired)
		data := decode[rateData](t, done.Data)
		// The recorded acquireAt, never one the request carried.
		if done.EventType != worlds.EventTypeRateAcquired || !data.AcquireAt.Equal(acquireAtOf(t, waiting)) || *data.CreatedSlot != slotOf(t, waiting) {
			t.Fatalf("committed %s %s", done.EventType, done.Data)
		}
		_, err = writeCall(w, runID, acquired)
		expectRefusal(t, err, worlds.ErrEntityConflict, "already acquired")
	})
}

// SDK: packages/world-local/src/storage/rate-limits.test.ts > rate limits on the Local World > admits a burst at once on an idle key, then one per interval
func TestSDKRateCreatedAdmitsABurstThenOnePerInterval(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		w := callWorld(t)
		runID := newCallRun(t, w)
		// 3 per minute with a full burst: three at once, then 20 s apart.
		call := map[string]any{"key": "bursty", "limit": 3, "burst": 3}
		var events []worlds.EventResult
		for range 4 {
			events = append(events, commitCall(t, w, runID, newRateCall(call)))
		}
		for index, want := range []worlds.EventType{worlds.EventTypeRateAcquired, worlds.EventTypeRateAcquired, worlds.EventTypeRateAcquired, worlds.EventTypeRateCreated} {
			if events[index].EventType != want {
				t.Fatalf("call %d committed %s, want %s", index, events[index].EventType, want)
			}
		}
		// Recorded, so a reservation made again allows the same burst.
		if burst := decode[rateData](t, events[0].Data).Burst; burst == nil || *burst != 3 {
			t.Fatalf("burst = %v", burst)
		}
		if gap := acquireAtOf(t, events[3]).Sub(acquireAtOf(t, events[0])); gap != 20*time.Second {
			t.Fatalf("gap = %s, want 20s", gap)
		}
	})
}

// SDK: packages/world-local/src/storage/rate-limits.test.ts > rate limits on the Local World > admits a burst larger than the limit, and refuses one past a day
func TestSDKRateCreatedAdmitsABurstOverTheLimitUpToADay(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		w := callWorld(t)
		runID := newCallRun(t, w)
		// 1 per minute, a burst of 5: five at once, then one per minute.
		for index := range 6 {
			event := commitCall(t, w, runID, newRateCall(map[string]any{"key": "saved", "burst": 5}))
			if want := index < 5; (event.EventType == worlds.EventTypeRateAcquired) != want {
				t.Fatalf("call %d committed %s", index, event.EventType)
			}
		}
		_, err := writeCall(w, runID, newRateCall(map[string]any{"burst": 0}))
		expectRefusal(t, err, worlds.ErrRateLimitCallInvalid, "burst must be a whole number")
		// 1 per minute saves up at most a day: a burst of 1 + 24 * 60.
		_, err = writeCall(w, runID, newRateCall(map[string]any{"burst": 1 + 24*60 + 1}))
		expectRefusal(t, err, worlds.ErrRateLimitCallInvalid, "more than 24 hours")
	})
}

// SDK: packages/world-local/src/storage/rate-limits.test.ts > rate limits on the Local World > keeps the burst when it reserves a late wake again
func TestSDKRateAcquiredLateKeepsTheBurst(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		w := callWorld(t)
		runID := newCallRun(t, w)
		// 2 per minute with a burst of 2: two at once, then 30 s apart.
		call := map[string]any{"key": "bursty-late", "limit": 2, "burst": 2}
		commitCall(t, w, runID, newRateCall(call))
		commitCall(t, w, runID, newRateCall(call))
		waiting := commitCall(t, w, runID, newRateCall(call))
		time.Sleep(time.Until(acquireAtOf(t, waiting).Add(rateGrace(time.Minute, 0) + time.Millisecond)))
		late := commitCall(t, w, runID, rateAcquired(t, w, runID, waiting))
		if data := decode[rateData](t, late.Data); data.Burst == nil || *data.Burst != 2 || data.LateWakes != 1 {
			t.Fatalf("committed %s", late.Data)
		}
	})
}

// SDK: packages/world-local/src/storage/rate-limits.test.ts > rate limits on the Local World > reserves a call again when it wakes past its grace window
func TestSDKRateAcquiredPastItsGraceIsReservedAgain(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		w := callWorld(t)
		runID := newCallRun(t, w)
		commitCall(t, w, runID, newRateCall(nil))
		waiting := commitCall(t, w, runID, newRateCall(nil))
		acquired := rateAcquired(t, w, runID, waiting)

		// Overslept, and meanwhile a third call took the key's next slot.
		time.Sleep(time.Until(acquireAtOf(t, waiting).Add(rateGrace(time.Minute, 0) + time.Millisecond)))
		third := commitCall(t, w, runID, newRateCall(nil))
		if third.EventType != worlds.EventTypeRateCreated {
			t.Fatalf("third committed %s", third.EventType)
		}
		late := commitCall(t, w, runID, acquired)
		if late.EventType != worlds.EventTypeRateCreated || correlationOf(t, w, runID, late) != acquired.CorrelationID {
			t.Fatalf("late claim committed %s", late.EventType)
		}
		// Behind the third call, not next to it.
		if !acquireAtOf(t, late).Equal(acquireAtOf(t, third).Add(time.Minute)) {
			t.Fatalf("slot %s, third call's %s", acquireAtOf(t, late), acquireAtOf(t, third))
		}
		// The old rate_created is settled; the new one is the call's.
		_, err := writeCall(w, runID, acquired)
		expectRefusal(t, err, worlds.ErrEntityConflict, "already acquired")
		if data := decode[rateData](t, late.Data); data.LateWakes != 1 {
			t.Fatalf("lateWakes = %d, want 1", data.LateWakes)
		}
	})
}

// SDK: packages/world-local/src/storage/rate-limits.test.ts > rate limits on the Local World > lets a call late on every wake through at its largest grace
func TestSDKRateAcquiredLateOnEveryWakeGoesAheadAtItsLargestGrace(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		w := callWorld(t)
		runID, waiting := lateTwice(t, w, time.Now().Add(time.Hour))
		slot := acquireAtOf(t, waiting)
		time.Sleep(time.Until(slot.Add(rateGrace(time.Minute, 2) + time.Millisecond)))
		through := commitCall(t, w, runID, rateAcquired(t, w, runID, waiting))
		if through.EventType != worlds.EventTypeRateAcquired || !acquireAtOf(t, through).Equal(slot) {
			t.Fatalf("committed %s %s", through.EventType, through.Data)
		}
	})
}

// SDK: packages/world-local/src/storage/rate-limits.test.ts > rate limits on the Local World > reserves it again past the ceiling, keeping the count at its largest
func TestSDKRateAcquiredPastTheCeilingIsReservedAgain(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		w := callWorld(t)
		runID, waiting := lateTwice(t, w, time.Now().Add(time.Hour))
		time.Sleep(time.Until(acquireAtOf(t, waiting).Add(rateLateAdmitMax(time.Minute) + time.Millisecond)))
		// Another call takes the key's slot, so the call waits behind it.
		commitCall(t, w, runID, newRateCall(nil))
		again := commitCall(t, w, runID, rateAcquired(t, w, runID, waiting))
		if again.EventType != worlds.EventTypeRateCreated || decode[rateData](t, again.Data).LateWakes != 2 {
			t.Fatalf("committed %s %s", again.EventType, again.Data)
		}
	})
}

// SDK: packages/world-local/src/storage/rate-limits.test.ts > rate limits on the Local World > fails a late admission past the call deadline
func TestSDKRateAcquiredLateFailsPastItsDeadline(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		w := callWorld(t)
		// The two reservations made again put its slot about 300 s out; the
		// third wake is 24 s after that. A deadline in between lets it be
		// reserved, but not go ahead.
		runID, waiting := lateTwice(t, w, time.Now().Add(310*time.Second))
		slot := acquireAtOf(t, waiting)
		if expiresAt := decode[rateData](t, waiting.Data).ExpiresAt; slot.After(expiresAt) {
			t.Fatalf("slot %s after the deadline %s", slot, expiresAt)
		}
		time.Sleep(time.Until(slot.Add(rateGrace(time.Minute, 2) + time.Millisecond)))
		if failed := commitCall(t, w, runID, rateAcquired(t, w, runID, waiting)); failed.EventType != worlds.EventTypeRateFailed {
			t.Fatalf("committed %s", failed.EventType)
		}
	})
}

// SDK: packages/world-local/src/storage/rate-limits.test.ts > rate limits on the Local World > refuses rate events it may not decide
func TestSDKRateEventsTheWorldMayNotDecide(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		w := callWorld(t)
		older := newCallRun(t, w)
		setSpecVersion(t, w, older, worlds.SpecVersion)
		_, err := writeCall(w, older, newRateCall(nil))
		expectRefusal(t, err, worlds.ErrEventInvalid, "spec version")

		runID := newCallRun(t, w)
		_, err = w.EventsCreate(context.Background(), worlds.EventsCreateInput{RunID: runID, Event: newRateCall(nil)})
		expectRefusal(t, err, worlds.ErrEventInvalid, "(in-band)")
		_, err = writeCall(w, runID, worlds.EventsCreateRequest{EventType: worlds.EventTypeRateFailed, CorrelationID: "rate_x", Data: marshalData(protocol.RateFailedData{})})
		expectRefusal(t, err, worlds.ErrEventInvalid, "only by the World")
		_, err = writeCall(w, runID, newRateCall(map[string]any{"key": ""}))
		expectRefusal(t, err, worlds.ErrRateLimitCallInvalid, "non-empty")
		// None of those reserved anything.
		if event := commitCall(t, w, runID, newRateCall(nil)); event.EventType != worlds.EventTypeRateAcquired {
			t.Fatalf("committed %s", event.EventType)
		}
	})
}

// SDK: packages/world-local/src/storage/rate-limits.test.ts > rate limits on the Local World > reserves nothing for a finished run
func TestSDKRateCreatedReservesNothingForAFinishedRun(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		w := callWorld(t)
		runID := newCallRun(t, w)
		complete(t, w, runID)
		_, err := writeCall(w, runID, newRateCall(nil))
		expectRefusal(t, err, worlds.ErrEntityConflict, "terminal state")
		other := newCallRun(t, w)
		if event := commitCall(t, w, other, newRateCall(nil)); event.EventType != worlds.EventTypeRateAcquired {
			t.Fatalf("committed %s", event.EventType)
		}
	})
}

// SDK: packages/world-local/src/storage/rate-limits.test.ts > rate limits on the Local World > refuses a second rate_created for a call, reserving nothing
func TestSDKRateCreatedTwiceReservesNothing(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		w := callWorld(t)
		runID := newCallRun(t, w)
		call := newRateCall(nil)
		first := commitCall(t, w, runID, call)
		_, err := writeCall(w, runID, call)
		expectRefusal(t, err, worlds.ErrEntityConflict, "already exists")
		// The key's next slot is one interval after the first call's, not
		// two.
		next := commitCall(t, w, runID, newRateCall(nil))
		if gap := acquireAtOf(t, next).Sub(acquireAtOf(t, first)); gap != time.Minute {
			t.Fatalf("gap = %s, want 1m", gap)
		}
	})
}

// SDK: packages/world-local/src/storage/rate-limits.test.ts > rate limits on the Local World > refuses a late rate_acquired on a cancelled run, reserving nothing
func TestSDKRateAcquiredOnACancelledRunReservesNothing(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		w := callWorld(t)
		runID := newCallRun(t, w)
		commitCall(t, w, runID, newRateCall(nil))
		waiting := commitCall(t, w, runID, newRateCall(nil))
		slot := acquireAtOf(t, waiting)
		// Cancelled out of band, so the in-band fence does not stop the
		// wake.
		if _, err := w.EventsCreate(context.Background(), worlds.EventsCreateInput{RunID: runID, Event: worlds.EventsCreateRequest{EventType: worlds.EventTypeRunCancelled}}); err != nil {
			t.Fatal(err)
		}
		time.Sleep(time.Until(slot.Add(rateGrace(time.Minute, 0) + time.Millisecond)))
		_, err := writeCall(w, runID, rateAcquired(t, w, runID, waiting))
		expectRefusal(t, err, worlds.ErrEntityConflict, "terminal state")
		// Another run gets the slot right after the cancelled call's, which
		// it still holds, not one more interval later.
		other := newCallRun(t, w)
		if next := commitCall(t, w, other, newRateCall(nil)); !acquireAtOf(t, next).Equal(slot.Add(time.Minute)) {
			t.Fatalf("slot %s, want %s", acquireAtOf(t, next), slot.Add(time.Minute))
		}
	})
}

// SDK: packages/world-local/src/storage/rate-limits.test.ts > rate limits on the Local World > refuses a reserved $ key unless the call opts in
func TestSDKRateCreatedRefusesAReservedKeyUnlessAllowed(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		w := callWorld(t)
		runID := newCallRun(t, w)
		_, err := writeCall(w, runID, newRateCall(map[string]any{"key": "$sdk.internal"}))
		expectRefusal(t, err, worlds.ErrRateLimitCallInvalid, "reserved prefix")
		allowed := commitCall(t, w, runID, newRateCall(map[string]any{"key": "$sdk.internal", "allowReservedKey": true}))
		if allowed.EventType != worlds.EventTypeRateAcquired || strings.Contains(string(allowed.Data), "allowReservedKey") {
			t.Fatalf("committed %s %s", allowed.EventType, allowed.Data)
		}
	})
}

// SDK: packages/world-local/src/storage/rate-limits.test.ts > rate limits on the Local World > one key used with different settings > a new limit applies after the slots already reserved at the old one
func TestSDKRateKeyUsedWithANewLimit(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		w := callWorld(t)
		runID := newCallRun(t, w)
		// The old deployment: one per minute. Two calls hold the next minute.
		a := commitCall(t, w, runID, newRateCall(map[string]any{"key": "changed"}))
		b := commitCall(t, w, runID, newRateCall(map[string]any{"key": "changed"}))
		if gap := acquireAtOf(t, b).Sub(acquireAtOf(t, a)); gap != time.Minute {
			t.Fatalf("gap = %s", gap)
		}
		// The new deployment raises it to one per second. Its first call
		// still waits behind the old call's interval; after that, one per
		// second.
		c := commitCall(t, w, runID, newRateCall(map[string]any{"key": "changed", "limit": 60}))
		d := commitCall(t, w, runID, newRateCall(map[string]any{"key": "changed", "limit": 60}))
		if acquireAtOf(t, c).Sub(acquireAtOf(t, a)) != 2*time.Minute || acquireAtOf(t, d).Sub(acquireAtOf(t, c)) != time.Second {
			t.Fatalf("slots %s %s %s", acquireAtOf(t, a), acquireAtOf(t, c), acquireAtOf(t, d))
		}
	})
}

// SDK: packages/world-local/src/storage/rate-limits.test.ts > rate limits on the Local World > one key used with different settings > a call with a longer interval holds the key for every call after it
func TestSDKRateKeyHeldByACallWithALongerInterval(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		w := callWorld(t)
		runID := newCallRun(t, w)
		// Two call sites share a key: one at 60 per minute, one at 1 per day.
		fast := map[string]any{"key": "shared", "limit": 60, "periodMs": 60_000}
		daily := map[string]any{"key": "shared", "limit": 1, "periodMs": 24 * 60 * 60_000}
		x := commitCall(t, w, runID, newRateCall(fast))
		// The daily call only waits out the fast call's 1-second interval...
		y := commitCall(t, w, runID, newRateCall(daily))
		if gap := acquireAtOf(t, y).Sub(acquireAtOf(t, x)); gap != time.Second {
			t.Fatalf("gap = %s, want 1s", gap)
		}
		// ...but takes a whole day of the key: the next fast call waits a day.
		z := commitCall(t, w, runID, newRateCall(merge(fast, map[string]any{"expiresAt": protocol.Timestamp(time.Now().Add(48 * time.Hour).UnixMilli())})))
		if gap := acquireAtOf(t, z).Sub(acquireAtOf(t, y)); gap != 24*time.Hour {
			t.Fatalf("gap = %s, want 24h", gap)
		}
		// With a deadline before that, it fails instead, reserving nothing.
		impatient := commitCall(t, w, runID, newRateCall(merge(fast, map[string]any{"expiresAt": protocol.Timestamp(time.Now().Add(time.Minute).UnixMilli())})))
		if impatient.EventType != worlds.EventTypeRateFailed {
			t.Fatalf("committed %s", impatient.EventType)
		}
	})
}

// SDK: packages/world-local/src/storage/rate-limits.test.ts > rate limits on the Local World > one key used with different settings > a bursting call can go ahead of calls already waiting without one
func TestSDKRateKeyLetsABurstingCallGoAhead(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		w := callWorld(t)
		runID := newCallRun(t, w)
		plain := map[string]any{"key": "mixed", "limit": 10, "periodMs": 1000}
		// Five calls without a burst: one now, four waiting 100 ms apart.
		var queued []worlds.EventResult
		for range 5 {
			queued = append(queued, commitCall(t, w, runID, newRateCall(plain)))
		}
		if queued[4].EventType != worlds.EventTypeRateCreated {
			t.Fatalf("fifth call committed %s", queued[4].EventType)
		}
		// A call with a burst of 10 on the same key goes ahead at once.
		bursting := commitCall(t, w, runID, newRateCall(merge(plain, map[string]any{"burst": 10})))
		if bursting.EventType != worlds.EventTypeRateAcquired || !acquireAtOf(t, bursting).Before(acquireAtOf(t, queued[4])) {
			t.Fatalf("committed %s %s", bursting.EventType, bursting.Data)
		}
	})
}

// maxRateWait is the longest a rate limit call may wait for its slot: the
// World rules cap a later deadline to this long after they decide the call.
const maxRateWait = 30 * 24 * time.Hour

// rateGrace is how late a rate limit call of period may wake and still go
// ahead, as the World rules allow: a tenth of the period, between 5 seconds
// and a minute, doubled for each of its first two late wakes.
func rateGrace(period time.Duration, lateWakes uint32) time.Duration {
	first := min(max(5*time.Second, period/10), time.Minute)
	return first << min(lateWakes, 2)
}

// rateLateAdmitMax is the latest past its slot a call of period that woke
// late at the largest grace is still let through.
func rateLateAdmitMax(period time.Duration) time.Duration {
	return rateGrace(period, 2) + period
}

// TestHookCreatedIsFencedFirst checks an in-band hook_created whose count is
// stale is refused as superseded before its run's state is checked, so a
// superseded writer learns the counters even when the run has finished.
func TestHookCreatedIsFencedFirst(t *testing.T) {
	t.Parallel()
	world := storageWorld(t, Config{})
	runID := startedRun(t, world)
	appendEvent(t, world, runID, worlds.EventTypeRunCancelled, "", nil)
	stale, current := 7, 1
	_, err := claimToken(world, runID, "hook_a", "token", protocol.HookCreatedData{}, worlds.EventsCreateInput{InBand: true, ExpectedSeqInBand: new(stale)})
	superseded, ok := errors.AsType[*worlds.InBandSupersededError](err)
	if !ok || superseded.SeqInBand != 1 || superseded.Seq != 3 {
		t.Fatalf("stale hook_created on a finished run = %v", err)
	}
	_, err = claimToken(world, runID, "hook_a", "token", protocol.HookCreatedData{}, worlds.EventsCreateInput{InBand: true, ExpectedSeqInBand: new(current)})
	if !errors.Is(err, worlds.ErrEntityConflict) {
		t.Fatalf("current hook_created on a finished run = %v, want ErrEntityConflict", err)
	}
}

// TestHookCreatedRefusesANewerRun checks a hook is not created on a run of a
// newer spec version.
func TestHookCreatedRefusesANewerRun(t *testing.T) {
	t.Parallel()
	world := storageWorld(t, Config{})
	runID := startedRun(t, world)
	if err := world.write(t.Context(), func(s *store) error {
		run, err := s.getRun(runID)
		if err != nil {
			return err
		}
		run.SpecVersion = worlds.SpecVersionLocks + 1
		return s.putRun(run)
	}); err != nil {
		t.Fatal(err)
	}
	_, err := claimToken(world, runID, "hook_a", "token", protocol.HookCreatedData{}, worlds.EventsCreateInput{})
	if _, ok := errors.AsType[*worlds.RunNotSupportedError](err); !ok {
		t.Fatalf("hook_created on a newer run = %v, want a RunNotSupportedError", err)
	}
}

// SDK: packages/world-local/src/storage.test.ts > Storage > hooks > create > rejects retention beyond the 30-day default before writing Hook state
func TestSDKHookRetentionPastTheDefaultLimit(t *testing.T) {
	ctx := context.Background()
	t.Setenv("WORKFLOW_LOCAL_HOOK_RETENTION_LIMIT_DAYS", "")
	world := storageWorld(t, Config{})
	runID := startedRun(t, world)
	before, err := world.EventsList(ctx, worlds.EventsListInput{RunID: runID})
	if err != nil {
		t.Fatal(err)
	}
	until := time.Now().Add(31 * 24 * time.Hour)
	_, err = claimToken(world, runID, "hook_over_retention_limit", "over-retention-limit", protocol.HookCreatedData{TokenRetentionUntil: new(protocol.Timestamp(until.UnixMilli()))}, worlds.EventsCreateInput{})
	if !errors.Is(err, worlds.ErrEventInvalid) {
		t.Fatalf("hook retained for 31 days = %v, want ErrEventInvalid", err)
	}
	if _, err := world.HooksGet(ctx, worlds.HooksGetInput{HookID: "hook_over_retention_limit"}); !is[*worlds.HookNotFoundError](err) {
		t.Fatalf("refused hook = %v, want HookNotFoundError", err)
	}
	if after, err := world.EventsList(ctx, worlds.EventsListInput{RunID: runID}); err != nil || len(after.Data) != len(before.Data) || after.Snapshot != before.Snapshot {
		t.Fatalf("events after the refusal = %d, want %d (err %v)", len(after.Data), len(before.Data), err)
	}
}

// SDK: packages/world-local/src/storage.test.ts > Storage > hooks > create > accepts retention within the configured Local limit
func TestSDKHookRetentionWithinTheConfiguredLimit(t *testing.T) {
	t.Setenv("WORKFLOW_LOCAL_HOOK_RETENTION_LIMIT_DAYS", "60")
	world := storageWorld(t, Config{})
	runID := startedRun(t, world)
	until := time.Now().Add(31 * 24 * time.Hour)
	result, err := claimToken(world, runID, "hook_custom_retention_limit", "custom-retention-limit", protocol.HookCreatedData{TokenRetentionUntil: new(protocol.Timestamp(until.UnixMilli()))}, worlds.EventsCreateInput{})
	if err != nil || result.Hook == nil || result.Hook.HookID != "hook_custom_retention_limit" {
		t.Fatalf("hook retained for 31 days = %+v err = %v", result, err)
	}
}

// timeOf returns the time at names.
func timeOf(at protocol.Timestamp) time.Time { return time.UnixMilli(int64(at)).UTC() }

// row is what the lists' tests compare of a run, step or hook.
type row struct {
	at           time.Time
	id           string
	runID        worlds.RunID
	workflowName string
	status       worlds.Status
}

// storeRows runs fn in a write transaction.
func storeRows(t *testing.T, world *World, fn func(*store) error) {
	t.Helper()
	if err := world.write(context.Background(), fn); err != nil {
		t.Fatal(err)
	}
}

// rowPage returns page with its records as rows.
func rowPage[T any](page worlds.PaginatedResponse[T], toRow func(T) row) worlds.PaginatedResponse[row] {
	rows := []row{}
	for _, value := range page.Data {
		rows = append(rows, toRow(value))
	}
	return worlds.PaginatedResponse[row]{Data: rows, HasMore: page.HasMore, Cursor: page.Cursor}
}

// sortedPage returns the page of the rows that match, by sorting all of them.
func sortedPage(rows []row, pagination worlds.PaginationOptions, matches func(row) bool) worlds.PaginatedResponse[row] {
	sign := 1
	if pagination.SortOrder == worlds.SortOrderDescending {
		sign = -1
	}
	compare := func(value row, at int64, id string) int {
		order := cmp.Compare(value.at.UnixMilli(), at)
		if order == 0 && id != "" {
			order = strings.Compare(value.id, id)
		}
		return sign * order
	}
	after := parseEntityCursor(pagination.Cursor)
	matched := []row{}
	for _, value := range rows {
		if matches(value) && (after == nil || compare(value, after.at, after.id) > 0) {
			matched = append(matched, value)
		}
	}
	slices.SortFunc(matched, func(a, b row) int { return compare(a, b.at.UnixMilli(), b.id) })
	page := worlds.PaginatedResponse[row]{Data: matched[:min(len(matched), pagination.Limit)], HasMore: len(matched) > pagination.Limit}
	if len(page.Data) > 0 {
		last := page.Data[len(page.Data)-1]
		page.Cursor = entityCursor(last.at, last.id)
	}
	return page
}
