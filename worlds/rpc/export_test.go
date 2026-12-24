package rpc

import (
	"io"
	"net/http"

	"github.com/eriicafes/go-workflow/worlds"
)

// RPCOnlyHandler serves only world's RPC, which reports no stream routes, as
// a server without them does.
func RPCOnlyHandler(world worlds.World) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { handleRPC(w, r, rpcServer{world: world}) })
}

// ReadFeedFrames reads an event feed body as the client does.
func ReadFeedFrames(body io.Reader, onEvent func(worlds.Event)) error {
	return readFeedFrames(body, onEvent)
}

// ErrFeedEnded is the error of a feed the server ended.
var ErrFeedEnded = errFeedEnded
