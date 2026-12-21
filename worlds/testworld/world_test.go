package testworld_test

import (
	"testing"
	"time"

	"github.com/eriicafes/go-workflow/workflowtest"
	"github.com/eriicafes/go-workflow/worlds"
	"github.com/eriicafes/go-workflow/worlds/testworld"
)

func TestConformance(t *testing.T) {
	t.Parallel()
	workflowtest.Conformance(t, func(t *testing.T) worlds.World {
		world := testworld.New(nil)
		t.Cleanup(world.Close)
		return world
	})
}

func TestConformanceDelivery(t *testing.T) {
	t.Parallel()
	workflowtest.ConformanceDelivery(t, func(t *testing.T, executor worlds.Executor) worlds.World {
		world := testworld.New(executor)
		t.Cleanup(world.Close)
		return world
	})
}

func TestConformanceShared(t *testing.T) {
	t.Parallel()
	workflowtest.ConformanceShared(t, func(t *testing.T) (worlds.World, worlds.World) {
		world := testworld.New(nil)
		t.Cleanup(world.Close)
		return world, world
	})
}

func TestWorldVectors(t *testing.T) {
	t.Parallel()
	workflowtest.WorldVectors(t, func(t *testing.T, now func() time.Time) worlds.World {
		world := testworld.New(nil, testworld.WithClock(now))
		t.Cleanup(world.Close)
		return world
	}, nil)
}
