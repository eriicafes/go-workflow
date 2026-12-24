package rpc

import (
	"bufio"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"sync"

	"github.com/eriicafes/go-workflow/worlds"
	"github.com/fxamacker/cbor/v2"
)

// The server lists the optional members it serves in its spec's features,
// and the client chooses by them: it reads runs with runs.getMany, cancels
// them with runs.cancelMany and follows a run's events with the event feed
// only when the server listed each. A server that lists a member and then
// refuses it fails the call.

var (
	_ worlds.RunReadBatches   = (*Client)(nil)
	_ worlds.RunCancelBatches = (*Client)(nil)
	_ worlds.EventsSubscriber = (*Client)(nil)
)

// RunsGetMany reads the runs in one runs.getMany when the server lists
// getMany, and otherwise one at a time with runs.get, as
// worlds.GetRunsEach does.
func (c *Client) RunsGetMany(ctx context.Context, input worlds.RunsGetManyParams) ([]*worlds.Run, error) {
	spec, err := c.Spec(ctx)
	if err != nil {
		return nil, err
	}
	if !spec.Features.GetMany {
		return worlds.GetRunsEach(ctx, c, input)
	}
	var output []*worlds.Run
	err = c.call(ctx, "runs.getMany", input, &output)
	return output, err
}

// RunsCancelMany cancels the runs in one runs.cancelMany. It returns an error
// wrapping errors.ErrUnsupported when the server does not list cancelMany;
// worlds.CancelRuns then cancels them one at a time.
func (c *Client) RunsCancelMany(ctx context.Context, input worlds.RunsCancelManyRequest) (worlds.RunsCancelManyResult, error) {
	spec, err := c.Spec(ctx)
	if err != nil {
		return worlds.RunsCancelManyResult{}, err
	}
	if !spec.Features.CancelMany {
		return worlds.RunsCancelManyResult{}, fmt.Errorf("%w: the server does not list runs.cancelMany", errors.ErrUnsupported)
	}
	var output worlds.RunsCancelManyResult
	err = c.call(ctx, "runs.cancelMany", input, &output)
	return output, err
}

// EventsSubscribe follows the run's events after afterSlot over the
// server's event feed, when the server lists eventsFeed. Without it, it
// calls onError at once. The feed reports to onError when the server ends
// it, fails it or the body is cut off; it does not connect again.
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

// errFeedEnded is the error of a feed the server ended.
var errFeedEnded = errors.New("workflow: the server ended the event feed")

// readEventsFeed reads the run's event feed, passing each event to onEvent,
// and returns why it ended.
func (c *Client) readEventsFeed(ctx context.Context, runID worlds.RunID, afterSlot uint64, onEvent func(worlds.Event)) error {
	target := c.endpoint + "/runs/" + url.PathEscape(string(runID)) + "/events?afterSlot=" + strconv.FormatUint(afterSlot, 10)
	request, err := http.NewRequestWithContext(ctx, http.MethodGet, target, nil)
	if err != nil {
		return err
	}
	response, err := c.client.Do(request)
	if err != nil {
		return err
	}
	defer response.Body.Close()
	if response.StatusCode != http.StatusOK {
		return fmt.Errorf("workflow: event feed request failed with %s", response.Status)
	}
	return readFeedFrames(bufio.NewReader(response.Body), onEvent)
}

// readFeedFrames reads the frames of an event feed body, passing each event
// to onEvent, and returns errFeedEnded at an end frame, the RPC error of an
// error frame, or an error wrapping io.ErrUnexpectedEOF when the body ends
// without either.
func readFeedFrames(body io.Reader, onEvent func(worlds.Event)) error {
	for {
		meta, frame, err := readFrame(body)
		if err != nil {
			if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) {
				return fmt.Errorf("workflow: the event feed was cut off: %w", io.ErrUnexpectedEOF)
			}
			return err
		}
		var header streamReadFrame
		if err := cbor.Unmarshal(meta, &header); err != nil {
			return fmt.Errorf("workflow: decode event feed frame: %w", err)
		}
		switch header.Type {
		case "events":
			var events []worlds.Event
			if err := genericDecoding.Unmarshal(frame, &events); err != nil {
				return fmt.Errorf("workflow: decode event feed events: %w", err)
			}
			for _, event := range events {
				if err := fromWireEvents(&event); err != nil {
					return err
				}
				onEvent(event)
			}
		case "end":
			return errFeedEnded
		case "error":
			if header.Error == nil {
				return errors.New("workflow: the event feed failed")
			}
			return newRPCClientError(*header.Error)
		}
	}
}

// readFrame reads one frame, its meta and body, from body.
func readFrame(body io.Reader) (cbor.RawMessage, []byte, error) {
	meta, err := readLengthPrefixed(body)
	if err != nil {
		return nil, nil, err
	}
	frame, err := readLengthPrefixed(body)
	if errors.Is(err, io.EOF) {
		err = io.ErrUnexpectedEOF
	}
	return meta, frame, err
}

// readLengthPrefixed reads a u32_be length and that many bytes.
func readLengthPrefixed(body io.Reader) ([]byte, error) {
	var length [4]byte
	if _, err := io.ReadFull(body, length[:]); err != nil {
		return nil, err
	}
	data := make([]byte, binary.BigEndian.Uint32(length[:]))
	if _, err := io.ReadFull(body, data); err != nil {
		if errors.Is(err, io.EOF) {
			err = io.ErrUnexpectedEOF
		}
		return nil, err
	}
	return data, nil
}
