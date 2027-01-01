package localworld

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/eriicafes/go-workflow/worlds"
	"github.com/eriicafes/workflow-sdk-native/go/protocol"
)

// SDK: packages/world-local/src/storage/analytics-storage.test.ts > Local World analytics > runs > lists nothing from an empty data directory
// SDK: packages/world-local/src/storage/analytics-storage.test.ts > Local World analytics > runs > pages newest first by default, in storage order, both ways
func TestSDKAnalyticsRunsPageInStorageOrder(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	world := storageWorld(t, Config{})
	if page, err := world.Analytics().RunsList(ctx, worlds.AnalyticsRunsListInput{}); err != nil || page.Data == nil || len(page.Data) != 0 || page.Cursor != "" || page.HasMore {
		t.Fatalf("empty list = %+v, %v", page, err)
	}
	for range 5 {
		analyticsRun(t, world, "order", nil)
	}
	list := func(pagination worlds.PaginationOptions) worlds.PaginatedResponse[worlds.AnalyticsRun] {
		t.Helper()
		page, err := world.Analytics().RunsList(ctx, worlds.AnalyticsRunsListInput{Pagination: pagination})
		if err != nil {
			t.Fatal(err)
		}
		return page
	}
	stored, err := world.RunsList(ctx, worlds.RunsListInput{})
	if err != nil {
		t.Fatal(err)
	}
	want := runIDsOf(stored.Data, func(run worlds.Run) worlds.RunID { return run.RunID })
	if got := analyticsIDs(list(worlds.PaginationOptions{})); !slices.Equal(got, want) {
		t.Fatalf("default order = %v, want storage's %v", got, want)
	}
	for _, order := range []worlds.SortOrder{worlds.SortOrderDescending, worlds.SortOrderAscending} {
		var got []worlds.RunID
		var sizes []int
		pagination := worlds.PaginationOptions{Limit: 2, SortOrder: order}
		for {
			page := list(pagination)
			got, sizes = append(got, analyticsIDs(page)...), append(sizes, len(page.Data))
			if !page.HasMore {
				break
			}
			pagination.Cursor = page.Cursor
		}
		if !slices.Equal(got, want) || !slices.Equal(sizes, []int{2, 2, 1}) {
			t.Fatalf("%s pages = %v of sizes %v, want %v", order, got, sizes, want)
		}
		slices.Reverse(want)
	}
	// A storage cursor pages the analytics list the same way.
	first, err := world.RunsList(ctx, worlds.RunsListInput{Pagination: worlds.PaginationOptions{Limit: 2}})
	if err != nil {
		t.Fatal(err)
	}
	if got := analyticsIDs(list(worlds.PaginationOptions{Limit: 2, Cursor: first.Cursor})); !slices.Equal(got, want[2:4]) {
		t.Fatalf("page after a storage cursor = %v, want %v", got, want[2:4])
	}
}

// SDK: packages/world-local/src/storage/analytics-storage.test.ts > Local World analytics > runs > defaults to a page of 40 and bounds the limit like world-vercel
func TestSDKAnalyticsRunsPageLimit(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	world := storageWorld(t, Config{})
	for range 41 {
		analyticsRun(t, world, "order", nil)
	}
	for limit, want := range map[int]int{0: 40, 100: 41} {
		page, err := world.Analytics().RunsList(ctx, worlds.AnalyticsRunsListInput{Pagination: worlds.PaginationOptions{Limit: limit}})
		if err != nil || len(page.Data) != want || page.HasMore != (want == 40) {
			t.Fatalf("limit %d = %d runs, more %v, %v", limit, len(page.Data), page.HasMore, err)
		}
	}
	for _, limit := range []int{-1, 101} {
		_, err := world.Analytics().RunsList(ctx, worlds.AnalyticsRunsListInput{Pagination: worlds.PaginationOptions{Limit: limit}})
		if !errors.Is(err, worlds.ErrInvalidArgument) {
			t.Fatalf("limit %d = %v, want ErrInvalidArgument", limit, err)
		}
	}
}

// SDK: packages/world-local/src/storage/analytics-storage.test.ts > Local World analytics > runs > filters by workflow name and status
// SDK: packages/world-local/src/storage/analytics-storage.test.ts > Local World analytics > runs > filters by every attribute pair, latest write wins
// SDK: packages/world-local/src/storage/analytics-storage.test.ts > Local World analytics > runs > rejects attribute filters world-vercel rejects
func TestSDKAnalyticsRunsFilters(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	world := storageWorld(t, Config{})
	a := analyticsRun(t, world, "order", map[string]string{"region": "eu", "tier": "gold"})
	b := analyticsRun(t, world, "order", map[string]string{"region": "eu"})
	c := analyticsRun(t, world, "digest", map[string]string{"region": "us"})
	odd := analyticsRun(t, world, "order", map[string]string{`a.b "c"`: "v"})
	appendEvent(t, world, c, worlds.EventTypeRunStarted, "", nil)
	// b moves to us: it no longer matches eu.
	if _, err := world.RunsSetAttributes(ctx, worlds.RunsSetAttributesInput{RunID: b, Changes: []worlds.AttributeChange{{Key: "region", Value: new("us")}}}); err != nil {
		t.Fatal(err)
	}
	attributes := func(pairs ...string) worlds.AnalyticsRunsListInput {
		input := worlds.AnalyticsRunsListInput{Attributes: map[string]string{}}
		for i := 0; i < len(pairs); i += 2 {
			input.Attributes[pairs[i]] = pairs[i+1]
		}
		return input
	}
	running := []worlds.Status{worlds.StatusRunning}
	for name, test := range map[string]struct {
		input worlds.AnalyticsRunsListInput
		want  []worlds.RunID
	}{
		"workflow name":            {worlds.AnalyticsRunsListInput{WorkflowName: "order"}, []worlds.RunID{odd, b, a}},
		"status":                   {worlds.AnalyticsRunsListInput{Status: running}, []worlds.RunID{c}},
		"several statuses":         {worlds.AnalyticsRunsListInput{Status: append(running, worlds.StatusPending)}, []worlds.RunID{odd, c, b, a}},
		"workflow name and status": {worlds.AnalyticsRunsListInput{WorkflowName: "order", Status: running}, nil},
		"unknown workflow":         {worlds.AnalyticsRunsListInput{WorkflowName: "nope"}, nil},
		"attribute":                {attributes("region", "eu"), []worlds.RunID{a}},
		"changed attribute":        {attributes("region", "us"), []worlds.RunID{c, b}},
		"two attributes":           {attributes("region", "eu", "tier", "gold"), []worlds.RunID{a}},
		"one of two attributes":    {attributes("region", "us", "tier", "gold"), nil},
		"missing attribute":        {attributes("missing", "x"), nil},
		"no attributes":            {attributes(), []worlds.RunID{odd, c, b, a}},
		"key with path characters": {attributes(`a.b "c"`, "v"), []worlds.RunID{odd}},
	} {
		page, err := world.Analytics().RunsList(ctx, test.input)
		if got := analyticsIDs(page); err != nil || !slices.Equal(got, test.want) {
			t.Errorf("%s = %v, %v, want %v", name, got, err, test.want)
		}
	}
	nine := worlds.AnalyticsRunsListInput{Attributes: map[string]string{}}
	for i := range 9 {
		nine.Attributes[fmt.Sprint("k", i)] = "v"
	}
	for name, input := range map[string]worlds.AnalyticsRunsListInput{
		"nine attributes": nine, "long value": attributes("k", strings.Repeat("x", 300)), "empty key": attributes("", "v"),
	} {
		if _, err := world.Analytics().RunsList(ctx, input); !errors.Is(err, worlds.ErrInvalidArgument) {
			t.Errorf("%s = %v, want ErrInvalidArgument", name, err)
		}
	}
}

// SDK: packages/world-local/src/storage/analytics-storage.test.ts > Local World analytics > runs > keeps runs active in a startTime/endTime window
// SDK: packages/world-local/src/storage/analytics-storage.test.ts > Local World analytics > runs > rejects a half or malformed window
// SDK: packages/world-local/src/storage/analytics-storage.test.ts > Local World analytics > runs > never fails a window for being old: there is no plan window
// SDK: packages/world-local/src/storage/analytics-storage.test.ts > Local World analytics > attributes > keeps runs active in the window and is empty without runs
func TestSDKAnalyticsWindow(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx := context.Background()
		world := storageWorld(t, Config{})
		if page, err := world.Analytics().AttributesList(ctx, worlds.AnalyticsAttributesListInput{}); err != nil || page.Data == nil || len(page.Data) != 0 {
			t.Fatalf("attributes without runs = %+v, %v", page, err)
		}
		start := time.Now()
		at := func(minutes int) time.Time { return start.Add(time.Duration(minutes) * time.Minute) }
		early := analyticsRun(t, world, "order", map[string]string{"early": "1"})
		appendEvent(t, world, early, worlds.EventTypeRunStarted, "", nil)
		time.Sleep(time.Until(at(30)))
		appendEvent(t, world, early, worlds.EventTypeRunCompleted, "", protocol.RunCompletedData{})
		time.Sleep(time.Until(at(45)))
		spanning := analyticsRun(t, world, "order", map[string]string{"spanning": "1"})
		time.Sleep(time.Until(at(90)))
		inside := analyticsRun(t, world, "order", map[string]string{"inside": "1"})
		time.Sleep(time.Until(at(180)))
		after := analyticsRun(t, world, "order", map[string]string{"after": "1"})
		for name, test := range map[string]struct {
			from, to time.Time
			runs     []worlds.RunID
			keys     []string
		}{
			"active in the window":    {at(60), at(120), []worlds.RunID{inside, spanning}, []string{"inside", "spanning"}},
			"the edges are inclusive": {at(30), at(30), []worlds.RunID{early}, []string{"early"}},
			"any age":                 {time.Unix(0, 0), at(1 << 20), []worlds.RunID{after, inside, spanning, early}, []string{"after", "early", "inside", "spanning"}},
		} {
			runs, err := world.Analytics().RunsList(ctx, worlds.AnalyticsRunsListInput{StartTime: &test.from, EndTime: &test.to})
			if got := analyticsIDs(runs); err != nil || !slices.Equal(got, test.runs) {
				t.Errorf("%s: runs = %v, %v, want %v", name, got, err, test.runs)
			}
			attributes, err := world.Analytics().AttributesList(ctx, worlds.AnalyticsAttributesListInput{StartTime: &test.from, EndTime: &test.to})
			if got := attributeKeys(attributes); err != nil || !slices.Equal(got, test.keys) {
				t.Errorf("%s: attributes = %v, %v, want %v", name, got, err, test.keys)
			}
		}
		for name, window := range map[string][2]*time.Time{
			"no end": {new(at(0)), nil}, "no start": {nil, new(at(0))}, "ends before it starts": {new(at(1)), new(at(0))},
		} {
			if _, err := world.Analytics().RunsList(ctx, worlds.AnalyticsRunsListInput{StartTime: window[0], EndTime: window[1]}); !errors.Is(err, worlds.ErrInvalidArgument) {
				t.Errorf("%s: runs = %v, want ErrInvalidArgument", name, err)
			}
			if _, err := world.Analytics().AttributesList(ctx, worlds.AnalyticsAttributesListInput{StartTime: window[0], EndTime: window[1]}); !errors.Is(err, worlds.ErrInvalidArgument) {
				t.Errorf("%s: attributes = %v, want ErrInvalidArgument", name, err)
			}
		}
	})
}

// SDK: packages/world-local/src/storage/analytics-storage.test.ts > Local World analytics > runs > scopes tags as storage does: get is scoped, list reads every tag
func TestSDKAnalyticsRunsScopeTags(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	dir := t.TempDir()
	untagged := storageWorld(t, Config{DataDir: dir})
	tagged := storageWorld(t, Config{DataDir: dir, Tag: "vitest-0"})
	other := storageWorld(t, Config{DataDir: dir, Tag: "vitest-1"})
	first := analyticsRun(t, untagged, "order", nil)
	second := analyticsRun(t, tagged, "digest", nil)
	for _, runID := range []worlds.RunID{first, second} {
		if run, err := tagged.Analytics().RunsGet(ctx, worlds.AnalyticsRunsGetInput{RunID: runID}); err != nil || run.RunID != runID {
			t.Fatalf("tagged get = %+v, %v", run, err)
		}
	}
	for _, world := range []*World{untagged, other} {
		if _, err := world.Analytics().RunsGet(ctx, worlds.AnalyticsRunsGetInput{RunID: second}); !errors.Is(err, worlds.ErrRunNotFound) {
			t.Fatalf("get of another tag's run = %v, want ErrRunNotFound", err)
		}
	}
	for _, world := range []*World{untagged, tagged, other} {
		page, err := world.Analytics().RunsList(ctx, worlds.AnalyticsRunsListInput{})
		if got := analyticsIDs(page); err != nil || !slices.Equal(got, []worlds.RunID{second, first}) {
			t.Fatalf("list = %v, %v, want every tag's runs", got, err)
		}
	}
}

// SDK: packages/world-local/src/storage/analytics-storage.test.ts > Local World analytics > attributes > lists keys alphabetically with run counts and first/last seen
// SDK: packages/world-local/src/storage/analytics-storage.test.ts > Local World analytics > attributes > pages by key, both ways
func TestSDKAnalyticsAttributes(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx := context.Background()
		world := storageWorld(t, Config{})
		a := analyticsRun(t, world, "order", map[string]string{"region": "eu", "tier": "gold"})
		created := time.Now()
		time.Sleep(5 * time.Second)
		analyticsRun(t, world, "digest", map[string]string{"region": "us"})
		time.Sleep(4 * time.Second)
		if _, err := world.RunsSetAttributes(ctx, worlds.RunsSetAttributesInput{RunID: a, Changes: []worlds.AttributeChange{{Key: "zone", Value: new("z1")}}}); err != nil {
			t.Fatal(err)
		}
		updated := time.Now()
		list := func(input worlds.AnalyticsAttributesListInput) worlds.PaginatedResponse[worlds.AnalyticsAttribute] {
			t.Helper()
			page, err := world.Analytics().AttributesList(ctx, input)
			if err != nil {
				t.Fatal(err)
			}
			return page
		}
		page := list(worlds.AnalyticsAttributesListInput{})
		if page.Cursor != "zone" || page.HasMore || !slices.Equal(attributeKeys(page), []string{"region", "tier", "zone"}) {
			t.Fatalf("attributes = %+v", page)
		}
		for i, count := range []int{2, 1, 1} {
			if got := page.Data[i]; got.RunCount != count || !got.FirstSeenAt.Equal(created) || !got.LastSeenAt.Equal(updated) {
				t.Errorf("attribute = %+v, want %d runs seen from %s to %s", got, count, created, updated)
			}
		}
		if page := list(worlds.AnalyticsAttributesListInput{WorkflowName: "digest"}); !slices.Equal(attributeKeys(page), []string{"region"}) || page.Data[0].RunCount != 1 {
			t.Fatalf("attributes of one workflow = %+v", page)
		}
		want := []string{"region", "tier", "zone"}
		for _, order := range []worlds.SortOrder{worlds.SortOrderAscending, worlds.SortOrderDescending} {
			first := list(worlds.AnalyticsAttributesListInput{Pagination: worlds.PaginationOptions{Limit: 2, SortOrder: order}})
			rest := list(worlds.AnalyticsAttributesListInput{Pagination: worlds.PaginationOptions{Limit: 2, SortOrder: order, Cursor: first.Cursor}})
			if got := append(attributeKeys(first), attributeKeys(rest)...); !first.HasMore || rest.HasMore || !slices.Equal(got, want) {
				t.Fatalf("%s pages = %v, want %v", order, got, want)
			}
			slices.Reverse(want)
		}
		if _, err := world.Analytics().AttributesList(ctx, worlds.AnalyticsAttributesListInput{Pagination: worlds.PaginationOptions{Limit: 101}}); !errors.Is(err, worlds.ErrInvalidArgument) {
			t.Fatalf("limit 101 = %v, want ErrInvalidArgument", err)
		}
	})
}

// SDK: packages/world-local/src/storage/analytics-storage.test.ts > Local World analytics > attributes > lists only text values, as the runs.list attribute filter matches them
func TestSDKAnalyticsAttributesAreText(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	world := storageWorld(t, Config{})
	runID := analyticsRun(t, world, "order", map[string]string{"region": "eu"})
	// Nothing in the World writes a value that isn't a string.
	if err := world.write(ctx, func(s *store) error {
		return s.exec("UPDATE runs SET doc = json_set(doc, '$.attributes.count', 7, '$.attributes.empty', json('null')) WHERE run_id = ?", string(runID))
	}); err != nil {
		t.Fatal(err)
	}
	attributes, err := world.Analytics().AttributesList(ctx, worlds.AnalyticsAttributesListInput{})
	if got := attributeKeys(attributes); err != nil || !slices.Equal(got, []string{"region"}) {
		t.Fatalf("attributes = %v, %v", got, err)
	}
	runs, err := world.Analytics().RunsList(ctx, worlds.AnalyticsRunsListInput{Attributes: map[string]string{"count": "7"}})
	if err != nil || len(runs.Data) != 0 {
		t.Fatalf("runs with a numeric attribute = %+v, %v", runs, err)
	}
}

func analyticsRun(t *testing.T, world *World, name string, attributes map[string]string) worlds.RunID {
	t.Helper()
	// Runs are listed by creation time in milliseconds.
	time.Sleep(time.Millisecond)
	runID := worlds.NewRunID()
	if _, err := world.EventsCreateRun(context.Background(), worlds.EventsCreateRunInput{RunID: runID, WorkflowName: name, Attributes: attributes}); err != nil {
		t.Fatal(err)
	}
	return runID
}

func analyticsIDs(page worlds.PaginatedResponse[worlds.AnalyticsRun]) []worlds.RunID {
	return runIDsOf(page.Data, func(run worlds.AnalyticsRun) worlds.RunID { return run.RunID })
}

func runIDsOf[T any](runs []T, id func(T) worlds.RunID) []worlds.RunID {
	var ids []worlds.RunID
	for _, run := range runs {
		ids = append(ids, id(run))
	}
	return ids
}

func attributeKeys(page worlds.PaginatedResponse[worlds.AnalyticsAttribute]) []string {
	var keys []string
	for _, attribute := range page.Data {
		keys = append(keys, attribute.Key)
	}
	return keys
}
