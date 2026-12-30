package runtime

import (
	"fmt"
	"reflect"
	"slices"
	"testing"

	"github.com/eriicafes/go-workflow/worlds"
)

// Every boolean feature names a World method, and the methods a World's
// features name are those the core reads back to the features.
func TestMethodsNameEveryFeature(t *testing.T) {
	all := worlds.Features{}
	value := reflect.ValueOf(&all).Elem()
	flags := 0
	for i := range value.NumField() {
		if field := value.Field(i); field.Kind() == reflect.Bool {
			field.SetBool(true)
			flags++
		}
	}
	got := methods(featuresWorld{features: all})
	if len(got) != flags || len(featureMethods) != flags {
		t.Fatalf("methods = %v for %d features", got, flags)
	}
	if !slices.Contains(got, "events.createBatch") || !slices.Contains(got, "analytics.*") {
		t.Fatalf("methods = %v", got)
	}
	if got := methods(featuresWorld{features: worlds.Features{CreateBatch: true}}); !slices.Equal(got, []string{"events.createBatch"}) {
		t.Fatalf("methods of a batch World = %v", got)
	}
}

// An answer a World's client can't read is one the core fails the run on.
func TestWorldErrorNamesAnUnreadableAnswer(t *testing.T) {
	got := worldError(fmt.Errorf("decode answer: %w", worlds.ErrWorldContract))
	if got.Code != "invalid_argument" || got.Sentinel != "world_contract" || got.Name == nil || *got.Name != "WorkflowWorldError" {
		t.Fatalf("unreadable answer = %+v", got)
	}
}

// featuresWorld is a World with the features it holds.
type featuresWorld struct {
	worlds.World
	features worlds.Features
}

func (w featuresWorld) Features() worlds.Features { return w.features }
