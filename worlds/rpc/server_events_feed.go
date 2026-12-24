package rpc

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"strconv"
	"sync"
	"time"

	"github.com/eriicafes/go-workflow/worlds"
)

// The event feed is a GET of <prefix>/runs/{runId}/events, with an optional
// afterSlot query parameter, which the server serves when its World pushes
// events (Features.EventsFeed). Its body is a sequence of frames in the
// stream read's encoding. An events frame's meta is {type: "events"}, and its
// body a CBOR array of the run's next events after afterSlot, in slot order,
// each as the RPC encodes an Event. A ping frame, {type: "ping"}, is sent
// when no other frame was sent for eventsFeedPing. An error frame,
// {type: "error", error}, carries an RPC error and ends the body, and an
// end frame, {type: "end"}, ends it when the World's feed ends. A body that
// ends without either was cut off, and the reader does not read again.

const (
	// eventsFeedRoute is the event feed route under an HTTP prefix.
	eventsFeedRoute = "/runs/{runId}/events"
	// eventsFeedPing is how long the feed waits for an event before it
	// sends a ping frame.
	eventsFeedPing = 15 * time.Second
)

// eventsFeedHandler returns the event feed endpoint for world. Mount it at
// GET <prefix>/runs/{runId}/events, the path Handler serves it at. A World
// without a feed answers with an error frame of errors.ErrUnsupported.
func eventsFeedHandler(world worlds.World) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var afterSlot uint64
		if value := r.URL.Query().Get("afterSlot"); value != "" {
			slot, err := strconv.ParseUint(value, 10, 64)
			if err != nil {
				http.Error(w, "workflow: afterSlot must be a non-negative integer", http.StatusBadRequest)
				return
			}
			afterSlot = slot
		}
		w.Header().Set("Content-Type", "application/octet-stream")
		w.Header().Set("Cache-Control", "no-store")
		w.Header().Set("X-Accel-Buffering", "no")
		w.WriteHeader(http.StatusOK)
		// The headers go at once, so the reader is answered before the
		// run's next event.
		_ = http.NewResponseController(w).Flush()
		sendEventsFeed(r.Context(), w, world, worlds.RunID(r.PathValue("runId")), afterSlot, eventsFeedPing)
	})
}

// sendEventsFeed writes the frames of runID's events after afterSlot to w
// until the World's feed fails or ctx is done, with a ping after each ping
// without another frame.
func sendEventsFeed(ctx context.Context, w http.ResponseWriter, world worlds.World, runID worlds.RunID, afterSlot uint64, ping time.Duration) {
	controller := http.NewResponseController(w)
	send := func(meta any, body []byte) bool {
		frame, err := encodeSocketFrame(meta, body)
		if err != nil {
			return false
		}
		if _, err := w.Write(frame); err != nil {
			return false
		}
		return controller.Flush() == nil
	}
	subscriber, ok := worlds.EventsFeed(world)
	if !ok {
		err := fmt.Errorf("%w: the World has no event feed", errors.ErrUnsupported)
		send(streamReadFrame{Type: "error", Error: newRPCError(err)}, nil)
		return
	}
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	var queue feedQueue
	queue.ready = make(chan struct{}, 1)
	unsubscribe := subscriber.EventsSubscribe(ctx, runID, afterSlot, queue.push, queue.fail)
	defer unsubscribe()
	timer := time.NewTimer(ping)
	defer timer.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-timer.C:
			if !send(streamReadFrame{Type: "ping"}, nil) {
				return
			}
		case <-queue.ready:
			events, err := queue.take()
			if len(events) > 0 {
				body, encodeErr := encodeFeedEvents(events)
				if encodeErr != nil {
					err = encodeErr
				} else if !send(streamReadFrame{Type: "events"}, body) {
					return
				}
			}
			if err != nil {
				if ctx.Err() == nil {
					send(streamReadFrame{Type: "error", Error: newRPCError(err)}, nil)
				}
				return
			}
		}
		timer.Reset(ping)
	}
}

// feedQueue holds the events a World pushed until the feed sends them, so
// the World's onEvent never blocks.
type feedQueue struct {
	mutex  sync.Mutex
	events []worlds.Event
	err    error
	ready  chan struct{}
}

func (q *feedQueue) push(event worlds.Event) {
	q.mutex.Lock()
	if q.err == nil {
		q.events = append(q.events, event)
	}
	q.mutex.Unlock()
	q.signal()
}

func (q *feedQueue) fail(err error) {
	if err == nil {
		err = errors.New("workflow: the event feed stopped")
	}
	q.mutex.Lock()
	if q.err == nil {
		q.err = err
	}
	q.mutex.Unlock()
	q.signal()
}

func (q *feedQueue) signal() {
	select {
	case q.ready <- struct{}{}:
	default:
	}
}

// take returns the events pushed since the last take, and the error that
// stopped the feed once they are all taken.
func (q *feedQueue) take() ([]worlds.Event, error) {
	q.mutex.Lock()
	defer q.mutex.Unlock()
	events := q.events
	q.events = nil
	return events, q.err
}

// encodeFeedEvents encodes the body of an events frame.
func encodeFeedEvents(events []worlds.Event) ([]byte, error) {
	wire := make([]worlds.Event, len(events))
	for i, event := range events {
		if err := toWireEvents(&event); err != nil {
			return nil, err
		}
		wire[i] = event
	}
	return marshalRPC(wire)
}
