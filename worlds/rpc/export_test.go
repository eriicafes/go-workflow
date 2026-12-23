package rpc

import (
	"net/http"

	"github.com/eriicafes/go-workflow/worlds"
)

// RPCOnlyHandler serves only world's RPC, which reports no stream routes, as
// a server without them does.
func RPCOnlyHandler(world worlds.World) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { handleRPC(w, r, rpcServer{world: world}) })
}
