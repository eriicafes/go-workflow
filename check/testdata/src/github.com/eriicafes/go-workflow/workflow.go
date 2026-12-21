// Package workflow is a stub of the workflow API for analyzer tests.
package workflow

import (
	"context"
	"io"
	"time"
)

func RandReader(ctx context.Context) io.Reader { return nil }

type Struct[Out any] struct{}

func (Struct[Out]) Workflow(Out) {}

type Result[T any] struct{}

type Registry struct{}

type Registration interface{ Register(r *Registry) }

func Register[In, Out any](r *Registry, fn func(context.Context, In) (Out, error)) {}

func RegisterLazy(r *Registry, registration Registration) {}

func Step[In, Out any](ctx context.Context, fn func(context.Context, In) (Out, error), input In) (Out, error) {
	var out Out
	return out, nil
}

func Background[In, Out any](ctx context.Context, fn func(context.Context, In) (Out, error), input In) *Result[Out] {
	return &Result[Out]{}
}

func Then[T, U any](ctx context.Context, source *Result[T], fn func(T, error) *Result[U]) *Result[U] {
	return &Result[U]{}
}

func Sleep(ctx context.Context, d time.Duration) error { return nil }

type StepOptions struct{ MaxRetries int }

func RegisterRollback[In any](r *Registry, fn func(context.Context, In) error, options ...StepOptions) {
}

func RegisterStep[In, Out any](r *Registry, fn func(context.Context, In) (Out, error), options ...StepOptions) {
}
