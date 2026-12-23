package localworld_test

import (
	"context"
	"fmt"
	"os"
	"testing"

	"github.com/eriicafes/go-workflow/internal/core"
)

// TestMain compiles the native core before any test's deadline starts.
func TestMain(m *testing.M) {
	if err := core.Warm(context.Background()); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	os.Exit(m.Run())
}
