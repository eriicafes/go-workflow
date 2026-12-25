package rpc_test

import (
	"testing"

	"github.com/eriicafes/go-workflow/internal/nativecore/nativecoretest"
	"github.com/eriicafes/go-workflow/worlds"
)

// TestMain compiles the native core before any test's deadline starts.
func TestMain(m *testing.M) { nativecoretest.Main(m) }

// jsonData returns event Data of eventType from its JSON view.
func jsonData(eventType worlds.EventType, text string) []byte {
	data, err := worlds.EventDataFromJSON(eventType, []byte(text))
	if err != nil {
		panic(err)
	}
	return data
}

// runCreatedJSON returns the Data of the run_created of input as JSON text,
// as RPC calls carry it.
func runCreatedJSON(input worlds.EventRunCreatedRequest) ([]byte, error) {
	data, err := worlds.RunCreatedData(input)
	if err != nil {
		return nil, err
	}
	return worlds.EventDataJSON(worlds.EventTypeRunCreated, data)
}
