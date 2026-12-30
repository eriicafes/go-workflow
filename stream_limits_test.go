package workflow

import (
	"bytes"
	"context"
	"errors"
	"slices"
	"testing"
	"testing/synctest"

	"github.com/eriicafes/go-workflow/worlds"
)

// heldSession is a write session whose writes wait for release.
type heldSession struct {
	release chan error
	batches [][]int
	stored  []byte
	seqs    []int
}

func (s *heldSession) Write(_ context.Context, chunkSeq int, chunks [][]byte) error {
	var sizes []int
	for _, chunk := range chunks {
		sizes = append(sizes, len(chunk))
		s.stored = append(s.stored, chunk...)
	}
	s.batches, s.seqs = append(s.batches, sizes), append(s.seqs, chunkSeq)
	return <-s.release
}

func (s *heldSession) Release(context.Context) error { return nil }
func (s *heldSession) Dispose(context.Context) error { return nil }
func (s *heldSession) Close(context.Context) error   { return nil }

// heldWriter returns an open writer that stores with a heldSession.
func heldWriter(t *testing.T) (*streamWriter, *heldSession) {
	session := &heldSession{release: make(chan error)}
	w := newPendingStreamWriter(t.Context(), worlds.NewRunID(), "stream")
	w.writer = session
	return w, session
}

func setenv(t *testing.T, vars map[string]string) {
	t.Helper()
	for name, value := range vars {
		t.Setenv(name, value)
	}
}

// TestWriterSplitsBatches checks a store takes the leading chunks that fit
// the batch limits, a larger chunk goes alone, and order is kept.
func TestWriterSplitsBatches(t *testing.T) {
	for _, test := range []struct {
		name  string
		vars  map[string]string
		sizes []int
		// want is the sizes of each batch. The first holds the first chunk
		// alone: its store begins as it is written.
		want [][]int
	}{
		{name: "count", vars: map[string]string{"WORKFLOW_STREAM_MAX_CHUNKS_PER_BATCH": "2"}, sizes: []int{1, 1, 1, 1}, want: [][]int{{1}, {1, 1}, {1}}},
		{name: "bytes", vars: map[string]string{"WORKFLOW_STREAM_MAX_BYTES_PER_BATCH": "10"}, sizes: []int{1, 4, 6, 1, 20, 3}, want: [][]int{{1}, {4, 6}, {1}, {20}, {3}}},
		{name: "defaults", sizes: []int{1, 1 << 19, 1 << 19, 1}, want: [][]int{{1}, {1 << 19, 1 << 19}, {1}}},
		{name: "invalid and below the minimum", vars: map[string]string{"WORKFLOW_STREAM_MAX_BYTES_PER_BATCH": "many", "WORKFLOW_STREAM_MAX_CHUNKS_PER_BATCH": "0"}, sizes: []int{1, 1, 1}, want: [][]int{{1}, {1}, {1}}},
	} {
		t.Run(test.name, func(t *testing.T) {
			setenv(t, test.vars)
			synctest.Test(t, func(t *testing.T) {
				w, session := heldWriter(t)
				var written []byte
				for i, size := range test.sizes {
					chunk := bytes.Repeat([]byte{byte('a' + i)}, size)
					written = append(written, chunk...)
					if err := w.writeFrame(chunk); err != nil {
						t.Fatal(err)
					}
					synctest.Wait()
				}
				for range test.want {
					session.release <- nil
				}
				if err := w.Flush(); err != nil {
					t.Fatal(err)
				}
				if !slices.EqualFunc(session.batches, test.want, slices.Equal) {
					t.Errorf("batches = %v, want %v", session.batches, test.want)
				}
				seq := 0
				for i, batch := range session.batches {
					if session.seqs[i] != seq {
						t.Errorf("batch %d at %d, want %d", i, session.seqs[i], seq)
					}
					seq += len(batch)
				}
				if !bytes.Equal(session.stored, written) {
					t.Errorf("chunks were stored out of order")
				}
			})
		})
	}
}

// TestWriteWaitsWhileTheBufferIsFull checks a write that reaches a buffer
// limit, chunks being stored included, waits for a store, or for its failure.
func TestWriteWaitsWhileTheBufferIsFull(t *testing.T) {
	for _, test := range []struct {
		name  string
		vars  map[string]string
		size  int
		fails bool
	}{
		{name: "bytes", vars: map[string]string{"WORKFLOW_STREAM_MAX_BUFFERED_BYTES": "30"}, size: 10},
		{name: "chunks", vars: map[string]string{"WORKFLOW_STREAM_MAX_INFLIGHT_CHUNKS": "3"}, size: 1},
		{name: "default", size: 3 << 20},
		{name: "failed store", vars: map[string]string{"WORKFLOW_STREAM_MAX_INFLIGHT_CHUNKS": "3"}, size: 1, fails: true},
	} {
		t.Run(test.name, func(t *testing.T) {
			setenv(t, test.vars)
			synctest.Test(t, func(t *testing.T) {
				w, session := heldWriter(t)
				chunk := make([]byte, test.size)
				for range 2 {
					if err := w.writeFrame(chunk); err != nil {
						t.Fatal(err)
					}
				}
				wrote := make(chan error, 1)
				go func() { wrote <- w.writeFrame(chunk) }()
				synctest.Wait()
				select {
				case err := <-wrote:
					t.Fatalf("the write did not wait: %v", err)
				default:
				}
				failure := errors.New("store failed")
				if test.fails {
					session.release <- failure
					if err := <-wrote; !errors.Is(err, failure) {
						t.Errorf("write = %v", err)
					}
					return
				}
				session.release <- nil
				if err := <-wrote; err != nil {
					t.Errorf("write = %v", err)
				}
				close(session.release)
				if err := w.Flush(); err != nil {
					t.Fatal(err)
				}
			})
		})
	}
}
