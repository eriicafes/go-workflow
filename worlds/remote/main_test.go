package remoteworld_test

import (
	"testing"

	"github.com/eriicafes/go-workflow/internal/nativecore/nativecoretest"
)

// TestMain compiles the native core before any test's deadline starts.
func TestMain(m *testing.M) { nativecoretest.Main(m) }
