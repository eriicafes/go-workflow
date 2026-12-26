package testsupport_test

import (
	"testing"
	"time"

	"github.com/eriicafes/go-workflow/internal/testsupport"
	"github.com/eriicafes/go-workflow/worlds"
	testingworld "github.com/eriicafes/go-workflow/worlds/testing"
)

func TestConformance(t *testing.T) {
	testingworld.Conformance(t, func(t *testing.T) worlds.World { return testsupport.New(t, nil, testsupport.HoldQueue()) })
}

func TestConformanceDelivery(t *testing.T) {
	testingworld.ConformanceDelivery(t, func(t *testing.T, executor worlds.Executor) worlds.World {
		return testsupport.New(t, executor)
	})
}

func TestWorldVectors(t *testing.T) {
	testingworld.WorldVectors(t, func(t *testing.T, now func() time.Time) worlds.World {
		return testsupport.New(t, nil, testsupport.HoldQueue(), testsupport.WithClock(now))
	}, nil)
}
