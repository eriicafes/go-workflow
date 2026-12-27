package nativecore_test

import (
	"context"
	"os"
	"path/filepath"
	"testing"

	native "github.com/eriicafes/workflow-sdk-native/go/core"

	"github.com/eriicafes/go-workflow/internal/nativecore"
)

// TestCoreOptionsFollowTheCacheDirectoryVariable checks CacheDirEnv
// sets the native core's compile cache: the default unset, none with
// "off", and a directory otherwise.
func TestCoreOptionsFollowTheCacheDirectoryVariable(t *testing.T) {
	for value, options := range map[string]int{"": 0, "off": 1, t.TempDir(): 1} {
		t.Setenv(nativecore.CacheDirEnv, value)
		if got := len(nativecore.Options()); got != options {
			t.Fatalf("%q: %d options, want %d", value, got, options)
		}
	}
}

// TestCoreOptionsCompileWithADirectoryTheyCannotUse checks the native core
// compiles when the directory CacheDirEnv names can't be used, here a
// regular file.
func TestCoreOptionsCompileWithADirectoryTheyCannotUse(t *testing.T) {
	file := filepath.Join(t.TempDir(), "file")
	if err := os.WriteFile(file, nil, 0o600); err != nil {
		t.Fatal(err)
	}
	t.Setenv(nativecore.CacheDirEnv, file)
	core, err := native.New(context.Background(), nativecore.Options()...)
	if err != nil {
		t.Fatal(err)
	}
	core.Close(context.Background())
}

// TestPreloadCompilesTheCoreTheProcessUses checks a call after Preload uses
// the core it compiles.
func TestPreloadCompilesTheCoreTheProcessUses(t *testing.T) {
	nativecore.Preload()
	nativecore.Preload()
	first, err := nativecore.Core(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	second, err := nativecore.Core(context.Background())
	if err != nil || first != second {
		t.Fatalf("a second core %p, want %p (%v)", second, first, err)
	}
}
