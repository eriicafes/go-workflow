package worlds_test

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

// eventJSON returns event Data in its JSON view.
func eventJSON(t *testing.T, eventType worlds.EventType, data []byte) []byte {
	t.Helper()
	text, err := worlds.EventDataJSON(eventType, data)
	if err != nil {
		t.Fatal(err)
	}
	return text
}
