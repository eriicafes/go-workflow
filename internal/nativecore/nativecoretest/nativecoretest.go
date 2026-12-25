// Package nativecoretest sets up the native core for the module's tests.
package nativecoretest

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"testing"

	"github.com/eriicafes/go-workflow/internal/nativecore"
)

// Main runs a package's tests once the native core is compiled, before any
// test's deadline starts: the compile takes seconds under the race
// detector. Unless nativecore.CacheDirEnv is set, the compiled core is
// cached in go-workflow-test-core under the system's temporary directory,
// which the module's test packages share, rather than the user's cache
// directory.
func Main(m *testing.M) {
	if os.Getenv(nativecore.CacheDirEnv) == "" {
		os.Setenv(nativecore.CacheDirEnv, filepath.Join(os.TempDir(), "go-workflow-test-core"))
	}
	if _, err := nativecore.Core(context.Background()); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	os.Exit(m.Run())
}
