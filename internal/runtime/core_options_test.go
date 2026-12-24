package runtime_test

import (
	"context"
	"os"
	"path/filepath"
	"testing"

	native "github.com/eriicafes/workflow-sdk-native/go/core"

	"github.com/eriicafes/go-workflow/internal/runtime"
)

// TestCoreOptionsFollowTheCacheDirectoryVariable checks CoreCacheDirEnv
// sets the native core's compile cache: the default unset, none with
// "off", and a directory otherwise.
func TestCoreOptionsFollowTheCacheDirectoryVariable(t *testing.T) {
	for value, options := range map[string]int{"": 0, "off": 1, t.TempDir(): 1} {
		t.Setenv(runtime.CoreCacheDirEnv, value)
		if got := len(runtime.CoreOptions()); got != options {
			t.Fatalf("%q: %d options, want %d", value, got, options)
		}
	}
}

// TestCoreOptionsCompileWithADirectoryTheyCannotUse checks the native core
// compiles when the directory CoreCacheDirEnv names can't be used, here a
// regular file.
func TestCoreOptionsCompileWithADirectoryTheyCannotUse(t *testing.T) {
	file := filepath.Join(t.TempDir(), "file")
	if err := os.WriteFile(file, nil, 0o600); err != nil {
		t.Fatal(err)
	}
	t.Setenv(runtime.CoreCacheDirEnv, file)
	core, err := native.New(context.Background(), runtime.CoreOptions()...)
	if err != nil {
		t.Fatal(err)
	}
	core.Close(context.Background())
}
