package remoteworld_test

import (
	"testing"

	"github.com/eriicafes/go-workflow/internal/coretest"
)

// TestMain compiles the native core before any test's deadline starts.
func TestMain(m *testing.M) { coretest.Main(m) }
