package rpc_test

import (
	"bytes"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"reflect"
	"testing"
	"time"

	"github.com/eriicafes/go-workflow/worlds/rpc"

	"github.com/eriicafes/go-workflow/internal/testsupport"
	"github.com/eriicafes/go-workflow/worlds"
	"github.com/fxamacker/cbor/v2"
)

// remoteVectors returns the World Remote vectors of kind, read from
// WORLD_REMOTE_VECTORS or the workflow-sdk-native checkout beside this
// module.
func remoteVectors(t *testing.T, kind string) map[string]map[string]any {
	t.Helper()
	directory := os.Getenv("WORLD_REMOTE_VECTORS")
	if directory == "" {
		directory = filepath.Join("..", "..", "workflow-sdk-native", "spec", "vectors", "world-remote")
	}
	files, err := filepath.Glob(filepath.Join(directory, "*.json"))
	if err != nil || len(files) == 0 {
		t.Skipf("no World Remote vectors in %s", directory)
	}
	vectors := map[string]map[string]any{}
	for _, file := range files {
		data, err := os.ReadFile(file)
		if err != nil {
			t.Fatal(err)
		}
		var vector map[string]any
		if err := json.Unmarshal(data, &vector); err != nil {
			t.Fatalf("%s: %v", file, err)
		}
		if vector["kind"] == kind {
			vectors[filepath.Base(file)] = vector
		}
	}
	return vectors
}

func TestRemoteVectorScripts(t *testing.T) {
	for file, vector := range remoteVectors(t, "remoteScript") {
		t.Run(file, func(t *testing.T) {
			world := testsupport.New(t, nil, testsupport.HoldQueue())
			defer world.Close()
			handler := rpc.Handler(world, "")
			vars := map[string]any{}
			for index, step := range vector["script"].([]any) {
				step := step.(map[string]any)
				call := step["call"].(map[string]any)
				request := map[string]any{"method": call["method"]}
				if input, ok := call["input"]; ok {
					request["input"] = vectorValue(substitute(input, vars))
				}
				if version, ok := call["rpcVersion"]; ok {
					request["rpcVersion"] = int(version.(float64))
				}
				body, err := cbor.Marshal(request)
				if err != nil {
					t.Fatal(err)
				}
				httpRequest := httptest.NewRequest(http.MethodPost, httpPrefix+"/rpc", bytes.NewReader(body))
				httpRequest.Header.Set("Content-Type", rpc.RPCContentType)
				response := httptest.NewRecorder()
				handler.ServeHTTP(response, httpRequest)
				var envelope map[string]any
				if err := cbor.Unmarshal(response.Body.Bytes(), &envelope); err != nil {
					t.Fatalf("step %d: %v", index, err)
				}
				where := fmt.Sprintf("step %d %s", index, call["method"])
				if want, ok := step["error"]; ok {
					if envelope["error"] == nil {
						t.Fatalf("%s: answered %v, want error %v", where, envelope["output"], want)
					}
					matchVector(t, where+" error", want, envelope["error"], vars)
					continue
				}
				if envelope["error"] != nil {
					t.Fatalf("%s: error %v", where, envelope["error"])
				}
				matchVector(t, where, step["output"], envelope["output"], vars)
			}
		})
	}
}

func TestRemoteVectorWireDecodes(t *testing.T) {
	for file, vector := range remoteVectors(t, "remoteWire") {
		t.Run(file, func(t *testing.T) {
			encoded, err := hex.DecodeString(vector["cbor"].(string))
			if err != nil {
				t.Fatal(err)
			}
			var decoded any
			if err := cbor.Unmarshal(encoded, &decoded); err != nil {
				t.Fatal(err)
			}
			matchVector(t, "value", vector["value"], decoded, map[string]any{})
		})
	}
}

func TestRemoteVectorEventsFeed(t *testing.T) {
	vectors := remoteVectors(t, "remoteEventsFeed")
	if len(vectors) != 3 {
		t.Fatalf("%d event feed vectors", len(vectors))
	}
	for file, vector := range vectors {
		t.Run(file, func(t *testing.T) {
			var reads []io.Reader
			for _, read := range vector["reads"].([]any) {
				data, err := hex.DecodeString(read.(string))
				if err != nil {
					t.Fatal(err)
				}
				reads = append(reads, bytes.NewReader(data))
			}
			var got []map[string]any
			err := rpc.ReadFeedFrames(io.MultiReader(reads...), func(event worlds.Event) {
				got = append(got, map[string]any{"eventId": string(event.EventID), "eventType": string(event.EventType)})
			})
			expect := asMap(vector["expect"])
			var want []map[string]any
			for _, event := range expect["events"].([]any) {
				want = append(want, asMap(event))
			}
			if !reflect.DeepEqual(got, want) {
				t.Fatalf("events = %v, want %v", got, want)
			}
			switch expect["end"] {
			case "end":
				if !errors.Is(err, rpc.ErrFeedEnded) {
					t.Fatalf("err = %v", err)
				}
			case "cutOff":
				if !errors.Is(err, io.ErrUnexpectedEOF) {
					t.Fatalf("err = %v", err)
				}
			case "error":
				if asMap(expect["error"])["sentinel"] != "run_not_found" || !errors.Is(err, worlds.ErrRunNotFound) {
					t.Fatalf("err = %v, want %v", err, expect["error"])
				}
			default:
				t.Fatalf("end %v", expect["end"])
			}
		})
	}
}

// vectorValue returns the CBOR value a marked JSON vector value stands for.
func vectorValue(value any) any {
	switch value := value.(type) {
	case []any:
		items := make([]any, len(value))
		for i, item := range value {
			items[i] = vectorValue(item)
		}
		return items
	case map[string]any:
		if encoded, ok := value["$bytes"].(string); ok {
			data, _ := base64.StdEncoding.DecodeString(encoded)
			return data
		}
		if inner, ok := value["$json"]; ok {
			data, _ := json.Marshal(inner)
			return data
		}
		if text, ok := value["$time"].(string); ok {
			at, _ := time.Parse(time.RFC3339Nano, text)
			return at
		}
		result := make(map[string]any, len(value))
		for key, item := range value {
			result[key] = vectorValue(item)
		}
		return result
	case float64:
		if value == float64(int64(value)) {
			return int64(value)
		}
		return value
	default:
		return value
	}
}

func substitute(value any, vars map[string]any) any {
	switch value := value.(type) {
	case []any:
		items := make([]any, len(value))
		for i, item := range value {
			items[i] = substitute(item, vars)
		}
		return items
	case map[string]any:
		if name, ok := value["$var"].(string); ok {
			return vars[name]
		}
		result := make(map[string]any, len(value))
		for key, item := range value {
			result[key] = substitute(item, vars)
		}
		return result
	default:
		return value
	}
}

// matchVector checks got against the expected vector value want: every key
// want names must match, and the markers match as the vectors describe.
func matchVector(t *testing.T, where string, want, got any, vars map[string]any) {
	t.Helper()
	switch want := want.(type) {
	case map[string]any:
		if _, ok := want["$any"]; ok {
			return
		}
		if name, ok := want["$capture"].(string); ok {
			vars[name] = got
			return
		}
		if name, ok := want["$var"].(string); ok {
			if !reflect.DeepEqual(got, vars[name]) {
				t.Errorf("%s: %v, want %s = %v", where, got, name, vars[name])
			}
			return
		}
		if _, ok := want["$bytes"]; ok {
			if !bytes.Equal(asBytes(got), vectorValue(want).([]byte)) {
				t.Errorf("%s: %q, want %q", where, asBytes(got), vectorValue(want))
			}
			return
		}
		if inner, ok := want["$json"]; ok {
			var decoded any
			if err := json.Unmarshal(asBytes(got), &decoded); err != nil {
				t.Errorf("%s: %q is not JSON", where, asBytes(got))
				return
			}
			matchVector(t, where, inner, decoded, vars)
			return
		}
		if text, ok := want["$time"].(string); ok {
			at, _ := time.Parse(time.RFC3339Nano, text)
			if gotTime, ok := got.(time.Time); !ok || !gotTime.Equal(at) {
				t.Errorf("%s: %v, want %s", where, got, text)
			}
			return
		}
		fields := asMap(got)
		if fields == nil {
			t.Errorf("%s: %#v, want a map", where, got)
			return
		}
		for key, item := range want {
			matchVector(t, where+"."+key, item, fields[key], vars)
		}
	case []any:
		items, _ := got.([]any)
		if len(items) != len(want) {
			t.Errorf("%s: %d items %v, want %d", where, len(items), got, len(want))
			return
		}
		for i, item := range want {
			matchVector(t, fmt.Sprintf("%s[%d]", where, i), item, items[i], vars)
		}
	case float64:
		if number, ok := asNumber(got); !ok || number != want {
			t.Errorf("%s: %v, want %v", where, got, want)
		}
	case nil:
		if got != nil {
			t.Errorf("%s: %v, want null", where, got)
		}
	default:
		if !reflect.DeepEqual(got, want) {
			t.Errorf("%s: %#v, want %#v", where, got, want)
		}
	}
}

func asMap(value any) map[string]any {
	switch value := value.(type) {
	case map[string]any:
		return value
	case map[any]any:
		result := make(map[string]any, len(value))
		for key, item := range value {
			result[fmt.Sprint(key)] = item
		}
		return result
	}
	return nil
}

func asBytes(value any) []byte {
	switch value := value.(type) {
	case []byte:
		return value
	case string:
		return []byte(value)
	}
	return nil
}

func asNumber(value any) (float64, bool) {
	switch value := value.(type) {
	case uint64:
		return float64(value), true
	case int64:
		return float64(value), true
	case float64:
		return value, true
	case float32:
		return float64(value), true
	}
	return 0, false
}
