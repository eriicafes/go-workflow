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

func Register[In, Out any](r *Registry, fn func(context.Context, In) (Out, error)) {}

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

func RegisterStep[In, Out any](r *Registry, fn func(context.Context, In) (Out, error), options ...StepOptions) {
}

type StreamWriter interface {
	io.Writer
	WriteValue(v any) error
}

type StreamReader interface {
	io.Reader
	TailIndex() (int, error)
}

type WriterOptions struct{ Name string }

type ReaderOptions struct{ Name string }

func Writer(ctx context.Context, options ...WriterOptions) (StreamWriter, error) { return nil, nil }

func Reader(ctx context.Context, options ...ReaderOptions) (StreamReader, error) { return nil, nil }

type NewStreamOptions struct{ Bytes bool }

func NewStream(ctx context.Context, options ...NewStreamOptions) (StreamWriter, StreamReader, error) {
	return nil, nil, nil
}

func Values[T any](reader StreamReader) func(func(T, error) bool) { return nil }
