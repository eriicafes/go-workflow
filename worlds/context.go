package worlds

import "context"

type worldContextKey struct{}

// NewContext returns a copy of ctx that carries world.
func NewContext(ctx context.Context, world World) context.Context {
	return context.WithValue(ctx, worldContextKey{}, world)
}

// FromContext returns the World NewContext put in ctx.
func FromContext(ctx context.Context) (World, bool) {
	world, ok := ctx.Value(worldContextKey{}).(World)
	return world, ok
}
