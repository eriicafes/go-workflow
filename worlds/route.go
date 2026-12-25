package worlds

import (
	"errors"
	"fmt"

	"github.com/eriicafes/go-workflow/internal/nativecore"
	"github.com/eriicafes/workflow-sdk-native/go/protocol"
)

// Route is how a World's queue routes a message, as the native core decides
// it for every World.
type Route struct {
	// GateKey is the gate the message takes, which lets one delivery of
	// it run at a time: a run's orchestrator message, other than an
	// intermediate hop of a wait's timer, takes its run's ID, and a lock
	// tick "lock-tick:" and its ID. Empty for a message that takes none.
	GateKey string
	// ConcurrencyKey is the key a queue that runs one message per key at a
	// time gives the message: a lock tick's gate, and a run's
	// orchestrator message's only for a run with one orchestrator at a
	// time, of spec version 9 or later by its own or its options'. Empty
	// for none.
	ConcurrencyKey string
	// SpecVersion is the spec version of the message's run: its run
	// input's, else its run context's, else its RunSpecVersion. Zero for
	// a message of no run.
	SpecVersion int
	// Coalescible reports that a message waiting behind its run's
	// delivery may be coalesced into it: it carries nothing the run's log
	// does not hold.
	Coalescible bool
}

// RouteMessage returns how a queue routes message sent with opts.
func RouteMessage(message QueuePayload, opts QueueOptions) (Route, error) {
	encoded, err := message.MarshalCBOR()
	if err != nil {
		return Route{}, err
	}
	var payload protocol.QueuePayload
	if err := protocol.Unmarshal(encoded, &payload); err != nil {
		return Route{}, fmt.Errorf("workflow: route the queue message: %w", err)
	}
	call := &protocol.PureCallRoute{Message: payload}
	if opts.SpecVersion > 0 {
		call.SpecVersion = new(uint32(opts.SpecVersion))
	}
	reply, err := nativecore.Pure(protocol.PureCall{Route: call})
	if err != nil {
		return Route{}, fmt.Errorf("workflow: route the queue message: %w", err)
	}
	if reply.Route == nil {
		return Route{}, errors.New("workflow: the core answered without a route")
	}
	route := Route{Coalescible: reply.Route.Coalescible}
	if key := reply.Route.GateKey; key != nil {
		route.GateKey = *key
	}
	if key := reply.Route.ConcurrencyKey; key != nil {
		route.ConcurrencyKey = *key
	}
	if spec := reply.Route.SpecVersion; spec != nil {
		route.SpecVersion = int(*spec)
	}
	return route, nil
}
