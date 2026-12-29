package rpc

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"strconv"
	"sync"
	"time"

	"github.com/eriicafes/go-workflow/internal/streamsocket"
	"github.com/eriicafes/go-workflow/worlds"
)

const (
	// eventsFeedPing is how long the feed is idle before it sends a ping.
	eventsFeedPing = 15 * time.Second
)

func (s *Server) eventsSubscribe(w http.ResponseWriter, r *http.Request) {
	query := r.URL.Query()
	runID := worlds.RunID(query.Get("runId"))
	if runID == "" {
		http.Error(w, "workflow/rpc: runId is required", http.StatusBadRequest)
		return
	}
	var afterSlot uint64
	if value := query.Get("afterSlot"); value != "" {
		slot, err := strconv.ParseUint(value, 10, 64)
		if err != nil {
			http.Error(w, "workflow/rpc: afterSlot must be a non-negative integer", http.StatusBadRequest)
			return
		}
		afterSlot = slot
	}
	w.Header().Set("Content-Type", "application/octet-stream")
	w.Header().Set("Cache-Control", "no-store")
	w.Header().Set("X-Accel-Buffering", "no")
	w.WriteHeader(http.StatusOK)
	// The headers go at once, so the reader is answered before the run's
	// next event.
	_ = http.NewResponseController(w).Flush()
	sendEventsFeed(r.Context(), w, s.world, runID, afterSlot, eventsFeedPing)
}

func sendEventsFeed(ctx context.Context, w http.ResponseWriter, world worlds.World, runID worlds.RunID, afterSlot uint64, ping time.Duration) {
	controller := http.NewResponseController(w)
	send := func(meta any, body []byte) bool {
		frame, err := streamsocket.EncodeFrame(meta, body)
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
		send(frameHeader{Type: "error", Error: newRPCError(err)}, nil)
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
			if !send(frameHeader{Type: "ping"}, nil) {
				return
			}
		case <-queue.ready:
			events, err := queue.take()
			if len(events) > 0 {
				body, encodeErr := encodeFeedEvents(events)
				if encodeErr != nil {
					err = encodeErr
				} else if !send(frameHeader{Type: "events"}, body) {
					return
				}
			}
			if err != nil {
				if ctx.Err() == nil {
					send(frameHeader{Type: "error", Error: newRPCError(err)}, nil)
				}
				return
			}
		}
		timer.Reset(ping)
	}
}

// feedQueue keeps the World's onEvent from blocking.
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
		err = errors.New("workflow/rpc: the event feed stopped")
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

// take returns the feed's error once every event is taken.
func (q *feedQueue) take() ([]worlds.Event, error) {
	q.mutex.Lock()
	defer q.mutex.Unlock()
	events := q.events
	q.events = nil
	return events, q.err
}

func encodeFeedEvents(events []worlds.Event) ([]byte, error) {
	wire := make([]worlds.Event, len(events))
	for i, event := range events {
		if err := eventDataToJSON(&event); err != nil {
			return nil, err
		}
		wire[i] = event
	}
	return marshalRPC(wire)
}
