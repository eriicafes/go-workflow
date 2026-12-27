package testingworld

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/eriicafes/go-workflow/internal/runtime"
	"github.com/eriicafes/go-workflow/worlds"
)

// Divergences names the World calls a World answers otherwise than the
// World vectors, by vector name and the call's index in its script, with
// why.
type Divergences map[string]map[int]string

// WorldVectors plays the World vectors of workflow-sdk-native
// (spec/vectors/world and spec/vectors/world-local), and the Store vectors
// (spec/vectors/store) that set no Store limits, against Worlds created by
// newWorld, a fresh World per vector. Each call is made at the time its
// entry names, which the World reads from now. A World passes a call when
// its answer holds what the vector's does, where a field one leaves out
// equals the other's default, leaving out what each World writes its own
// way: error messages and HTTP statuses, page cursors, maxEvents, a hook_received's resumeId,
// the lock ticks only some Worlds run, and a run_started's preload, which
// a World may leave out. A call that pages with a cursor
// of the vector's pages with the World's cursor from the same answer.
//
// A vector stops at its first call that diverges, as the Go Worlds all do
// or as diverges lists for this World, and fails when the World answers
// that call as the vector does.
//
// The vectors are read from the directory WORLD_VECTORS names, a
// checkout's spec/vectors, or else from a workflow-sdk-native checkout
// beside the working directory or one of its parents. The test is skipped
// when there are none.
func WorldVectors(t *testing.T, newWorld func(t *testing.T, now func() time.Time) worlds.World, diverges Divergences) {
	t.Helper()
	vectors := readWorldVectors(t)
	diverges = mergedDivergences(diverges)
	for _, vector := range vectors {
		t.Run(vector.Name, func(t *testing.T) {
			if len(vector.Limits) > 0 {
				t.Skip("the vector sets Store limits, which the World is configured with")
			}
			var clock atomic.Int64
			now := func() time.Time { return time.UnixMilli(clock.Load()).UTC() }
			world := newWorld(t, now)
			ctx := context.Background()
			// cursors holds the World's cursor for each the vector's
			// answers hold, which later calls page with.
			cursors := map[string]string{}
			for index, entry := range vector.Script {
				clock.Store(entry.Now)
				call, err := vectorCall(withWorldCursors(entry.Call, cursors))
				if err != nil {
					t.Fatalf("[%d] call: %v", index, err)
				}
				result := runtime.CallWorld(ctx, world, call)
				if result.Ok != nil && result.Ok.Event != nil {
					// A World may answer a write without the entity it
					// changed, which its callers read.
					if err := runtime.ReadEventEntity(ctx, world, result.Ok.Event); err != nil {
						t.Fatalf("[%d] reading the entity of the answer: %v", index, err)
					}
				}
				answer, err := vectorJSON(result)
				if err != nil {
					t.Fatalf("[%d] answer: %v", index, err)
				}
				matchCursors(entry.Result, answer, cursors)
				want, got := normalizeVectorValue(entry.Result), normalizeVectorValue(answer)
				want = withoutLeftOutPreload(entry.Call, want, got)
				path, differs := vectorDiff(want, got, "")
				if reason, ok := diverges[vector.Name][index]; ok {
					if !differs {
						t.Errorf("[%d] is listed as diverging (%s) but answers as the vector does", index, reason)
					}
					return
				}
				if differs {
					t.Fatalf("[%d] %s differs\nwant: %s\ngot:  %s", index, path, vectorText(want), vectorText(got))
				}
			}
		})
	}
	for name := range diverges {
		if !slices.ContainsFunc(vectors, func(vector worldVector) bool { return vector.Name == name }) {
			t.Errorf("no World vector is named %q", name)
		}
	}
}

// goWorldDivergences lists the calls every Go World answers otherwise than
// the World vectors, by the Go World contract.
var goWorldDivergences = Divergences{
	"an in-band write is stamped with its occurredAt": {
		1: "a run_started written in band with an occurredAt stamps its event with it, but the run's startedAt and updatedAt with the time the World wrote it",
	},
	"run_started on a running run appends nothing": {
		2: "a run_started of a running run answers with the run's log, as world-local's does",
	},
	"calls on a run that does not exist": {
		1: "a run_started carrying no creation for a run that does not exist is refused with run_not_found, where the reference World appends it to a log without a run",
	},
	"before single orchestrators, a lazy step_started also records a step_created": {
		2: "a step_started that creates its step on a run of spec version 8 records only the step_started, as on a newer run",
	},
	"calls the reference World does not serve": {
		0: "locks.tick is served, ticking a lock's waiters, rather than being refused as unimplemented",
	},
	"world-local runs no lock ticks: a waiting call names no tick and locks.tick is not served": {
		4: "the Go Worlds run lock ticks, so they serve locks.tick and a waiting lock_created names its tick",
	},
}

// mergedDivergences returns diverges with goWorldDivergences.
func mergedDivergences(diverges Divergences) Divergences {
	merged := Divergences{}
	for _, from := range []Divergences{goWorldDivergences, diverges} {
		for name, calls := range from {
			if merged[name] == nil {
				merged[name] = map[int]string{}
			}
			for index, reason := range calls {
				merged[name][index] = reason
			}
		}
	}
	return merged
}

// worldVector is a World or Store vector: calls in order, each with its
// time in Unix milliseconds and its result, and a Store vector's limits.
type worldVector struct {
	Name   string         `json:"name"`
	Kind   string         `json:"kind"`
	Limits map[string]any `json:"limits"`
	Script []struct {
		Now    int64 `json:"now"`
		Call   any   `json:"call"`
		Result any   `json:"result"`
	} `json:"script"`
}

// readWorldVectors returns the World vectors, skipping t when there are
// none.
func readWorldVectors(t *testing.T) []worldVector {
	t.Helper()
	directory := worldVectorsDir()
	var files []string
	for _, kind := range []string{"world", "world-local", "store"} {
		matches, _ := filepath.Glob(filepath.Join(directory, kind, "*.json"))
		files = append(files, matches...)
	}
	if len(files) == 0 {
		t.Skipf("no World vectors in %s; set WORLD_VECTORS to spec/vectors of a workflow-sdk-native checkout", directory)
	}
	var vectors []worldVector
	for _, file := range files {
		data, err := os.ReadFile(file)
		if err != nil {
			t.Fatal(err)
		}
		var vector worldVector
		if err := json.Unmarshal(data, &vector); err != nil {
			t.Fatalf("%s: %v", file, err)
		}
		if vector.Kind == "world" || vector.Kind == "store" {
			vectors = append(vectors, vector)
		}
	}
	return vectors
}

// worldVectorsDir returns WORLD_VECTORS, or else spec/vectors of the first
// workflow-sdk-native checkout beside the working directory or one of its
// parents.
func worldVectorsDir() string {
	if directory := os.Getenv("WORLD_VECTORS"); directory != "" {
		return directory
	}
	relative := filepath.Join("workflow-sdk-native", "spec", "vectors")
	directory, err := os.Getwd()
	if err != nil {
		return relative
	}
	for {
		candidate := filepath.Join(filepath.Dir(directory), relative)
		if info, err := os.Stat(candidate); err == nil && info.IsDir() {
			return candidate
		}
		parent := filepath.Dir(directory)
		if parent == directory {
			return relative
		}
		directory = parent
	}
}

// matchCursors records in cursors the World's cursor, in got, for each
// cursor the vector's answer, want, holds at the same place.
func matchCursors(want, got any, cursors map[string]string) {
	switch want := want.(type) {
	case map[string]any:
		got, _ := got.(map[string]any)
		for name, element := range want {
			from, isText := element.(string)
			if to, ok := got[name].(string); ok && isText && name == "cursor" {
				cursors[from] = to
				continue
			}
			matchCursors(element, got[name], cursors)
		}
	case []any:
		got, _ := got.([]any)
		for i := range min(len(want), len(got)) {
			matchCursors(want[i], got[i], cursors)
		}
	}
}

// withWorldCursors returns a vector's call with each cursor it pages with
// replaced by the World's.
func withWorldCursors(value any, cursors map[string]string) any {
	switch value := value.(type) {
	case map[string]any:
		replaced := make(map[string]any, len(value))
		for name, element := range value {
			if cursor, ok := element.(string); ok && name == "cursor" && cursors[cursor] != "" {
				replaced[name] = cursors[cursor]
				continue
			}
			replaced[name] = withWorldCursors(element, cursors)
		}
		return replaced
	case []any:
		replaced := make([]any, len(value))
		for i, element := range value {
			replaced[i] = withWorldCursors(element, cursors)
		}
		return replaced
	}
	return value
}

// withoutLeftOutPreload returns want without the preload of a run_started,
// its events and hasMore, when the World's answer, got, leaves the preload
// out, as a World may.
func withoutLeftOutPreload(call, want, got any) any {
	method, _ := field(call, "method").(string)
	eventType, _ := field(field(field(call, "input"), "event"), "eventType").(string)
	if method != "events.create" || eventType != string(worlds.EventTypeRunStarted) {
		return want
	}
	if events, _ := field(field(field(got, "ok"), "event"), "events").([]any); len(events) > 0 {
		return want
	}
	event, ok := field(field(want, "ok"), "event").(map[string]any)
	if !ok {
		return want
	}
	trimmed := make(map[string]any, len(event))
	for name, element := range event {
		if name != "events" && name != "hasMore" {
			trimmed[name] = element
		}
	}
	return map[string]any{"ok": map[string]any{"event": trimmed}}
}

// field returns the named field of value, a JSON object, or nil.
func field(value any, name string) any {
	object, _ := value.(map[string]any)
	return object[name]
}

// normalizeVectorValue returns value without what each World writes its own
// way: error messages and HTTP statuses, page cursors, maxEvents, which some Worlds report on
// more answers, allocated, which the reference World leaves its callers to
// infer, a hook_received's resumeId, the lockTick a World that runs
// lock ticks names, and an error's seq and seqInBand, which the SDK's
// InBandSupersededError carries but the World vectors leave out, and its HTTP
// status, which a World has only when it answers over HTTP. Wait IDs are written as the
// reference World writes them, {runId}:{correlationId}, rather than
// {runId}-{correlationId}.
func normalizeVectorValue(value any) any {
	switch value := value.(type) {
	case map[string]any:
		normalized := make(map[string]any, len(value))
		for name, element := range value {
			switch name {
			case "message", "cursor", "maxEvents", "allocated", "resumeId", "lockTick":
				continue
			}
			normalized[name] = normalizeVectorValue(element)
		}
		if _, refusal := normalized["sentinel"]; refusal {
			delete(normalized, "seq")
			delete(normalized, "seqInBand")
		}
		if _, refusal := normalized["code"]; refusal {
			delete(normalized, "status")
		}
		waitID, _ := normalized["waitId"].(string)
		runID, _ := normalized["runId"].(string)
		if rest, ok := strings.CutPrefix(waitID, runID+"-"); ok && runID != "" {
			normalized["waitId"] = runID + ":" + rest
		}
		return normalized
	case []any:
		normalized := make([]any, len(value))
		for i, element := range value {
			normalized[i] = normalizeVectorValue(element)
		}
		return normalized
	}
	return value
}

// vectorDiff reports the path at which got differs from want, other than in
// fields one of them leaves out and the other holds at its default.
func vectorDiff(want, got any, path string) (string, bool) {
	switch want := want.(type) {
	case map[string]any:
		got, ok := got.(map[string]any)
		if !ok {
			return path, true
		}
		for _, name := range sortedKeys(want) {
			other, ok := got[name]
			if !ok {
				if isVectorDefault(want[name]) {
					continue
				}
				return path + "." + name, true
			}
			if at, differs := vectorDiff(want[name], other, path+"."+name); differs {
				return at, true
			}
		}
		for _, name := range sortedKeys(got) {
			if _, ok := want[name]; !ok && !isVectorDefault(got[name]) {
				return path + "." + name, true
			}
		}
		return "", false
	case []any:
		got, ok := got.([]any)
		if !ok || len(got) != len(want) {
			return path, true
		}
		for i := range want {
			if at, differs := vectorDiff(want[i], got[i], fmt.Sprintf("%s[%d]", path, i)); differs {
				return at, true
			}
		}
		return "", false
	}
	if !reflect.DeepEqual(want, got) {
		return path, true
	}
	return "", false
}

// isVectorDefault reports whether value is its type's default: null, false
// or empty.
func isVectorDefault(value any) bool {
	switch value := value.(type) {
	case nil:
		return true
	case bool:
		return !value
	case string:
		return value == ""
	case []any:
		return len(value) == 0
	case map[string]any:
		return len(value) == 0
	}
	return false
}

func sortedKeys(object map[string]any) []string {
	keys := make([]string, 0, len(object))
	for key := range object {
		keys = append(keys, key)
	}
	slices.Sort(keys)
	return keys
}

func vectorText(value any) string {
	text, err := json.Marshal(value)
	if err != nil {
		return fmt.Sprint(value)
	}
	return string(text)
}
