package testworld

import (
	"context"

	"github.com/eriicafes/go-workflow/worlds"
)

// analytics is the World's worlds.Analytics, a type of its own because its
// RunsGet and RunsList share names with the World's storage methods.
type analytics struct {
	worlds.LogAnalytics
	world *World
}

func (a analytics) RunsGet(ctx context.Context, input worlds.AnalyticsRunsGetInput) (worlds.AnalyticsRun, error) {
	return a.world.analyticsRunsGet(ctx, input)
}
func (a analytics) RunsList(ctx context.Context, input worlds.AnalyticsRunsListInput) (worlds.Page[worlds.AnalyticsRun], error) {
	return a.world.analyticsRunsList(ctx, input)
}
func (a analytics) AttributesList(ctx context.Context, input worlds.AnalyticsAttributesListInput) (worlds.Page[worlds.AnalyticsAttribute], error) {
	return a.world.analyticsAttributesList(ctx, input)
}
