package rpc

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"sync"

	"github.com/eriicafes/go-workflow/internal/streamsocket"
	"github.com/eriicafes/go-workflow/worlds"
	"github.com/fxamacker/cbor/v2"
)

// EventsSubscribe calls onError at once when the server has no event feed, and
// does not connect again when the feed ends.
func (c *Client) EventsSubscribe(ctx context.Context, runID worlds.RunID, afterSlot uint64, onEvent func(worlds.Event), onError func(error)) func() {
	spec, err := c.Spec(ctx)
	if err == nil && !spec.Features.EventsFeed {
		err = fmt.Errorf("%w: the server lists no event feed", errors.ErrUnsupported)
	}
	if err != nil {
		onError(err)
		return func() {}
	}
	ctx, cancel := context.WithCancel(ctx)
	var (
		mutex   sync.Mutex
		stopped bool
		done    sync.WaitGroup
	)
	// deliver calls report unless the subscription stopped, holding the
	// lock so nothing is delivered once unsubscribe returns.
	deliver := func(report func()) {
		mutex.Lock()
		defer mutex.Unlock()
		if !stopped && ctx.Err() == nil {
			report()
		}
	}
	done.Go(func() {
		err := c.readEventsFeed(ctx, runID, afterSlot, func(event worlds.Event) {
			deliver(func() { onEvent(event) })
		})
		deliver(func() { onError(err) })
	})
	return func() {
		mutex.Lock()
		stopped = true
		mutex.Unlock()
		cancel()
		done.Wait()
	}
}

func (c *Client) readEventsFeed(ctx context.Context, runID worlds.RunID, afterSlot uint64, onEvent func(worlds.Event)) error {
	query := url.Values{"runId": {string(runID)}, "afterSlot": {strconv.FormatUint(afterSlot, 10)}}
	request, err := c.request(ctx, http.MethodGet, c.methodURL("events.subscribe", query), nil)
	if err != nil {
		return err
	}
	response, err := c.http.Do(request)
	if err != nil {
		return err
	}
	defer response.Body.Close()
	if response.StatusCode != http.StatusOK {
		return statusError{call: "event feed", code: response.StatusCode, status: response.Status}
	}
	return readFeedFrames(bufio.NewReader(response.Body), onEvent)
}

var errFeedEnded = errors.New("workflow/rpc: the server ended the event feed")

// readFeedFrames returns errFeedEnded at an end frame, and an error wrapping
// io.ErrUnexpectedEOF when the body was cut off.
func readFeedFrames(body io.Reader, onEvent func(worlds.Event)) error {
	for {
		meta, frame, err := streamsocket.ReadFrame(body)
		if err != nil {
			if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) {
				return fmt.Errorf("workflow/rpc: the event feed was cut off: %w", io.ErrUnexpectedEOF)
			}
			return err
		}
		var header frameHeader
		if err := cbor.Unmarshal(meta, &header); err != nil {
			return fmt.Errorf("workflow/rpc: decode event feed frame: %w", err)
		}
		switch header.Type {
		case "events":
			var events []worlds.Event
			if err := genericDecoding.Unmarshal(frame, &events); err != nil {
				return fmt.Errorf("workflow/rpc: decode event feed events: %w", err)
			}
			for _, event := range events {
				if err := eventDataFromJSON(&event); err != nil {
					return err
				}
				onEvent(event)
			}
		case "end":
			return errFeedEnded
		case "error":
			if header.Error == nil {
				return errors.New("workflow/rpc: the event feed failed")
			}
			return newRPCClientError(*header.Error)
		}
	}
}
