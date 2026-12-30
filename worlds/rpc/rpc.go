// Package rpc serves a World over HTTP with the World Remote protocol, and calls
// one served that way.
package rpc

import "github.com/eriicafes/go-workflow/worlds"

// Version is the version of the RPC protocol Server serves and Client speaks.
const Version = 1

// versionHeader is the request header a client sends its Version in.
const versionHeader = "X-Workflow-RPC-Version"

// Spec describes a World: what Server answers world.spec with, the
// handshake a client makes before it calls the World.
type Spec struct {
	// RPCVersion is the RPC protocol version of the server.
	RPCVersion int `cbor:"rpcVersion"`
	// SpecVersion is the spec version of the runs the World creates.
	SpecVersion int `cbor:"specVersion"`
	// DeploymentID is the World's deployment when it answered.
	DeploymentID string `cbor:"deploymentId"`
	// Environment is the environment the World's writes are attributed to
	// (worlds.Environments), or "" when it has none.
	Environment string `cbor:"environment"`
	// Capabilities are the World's capabilities that the RPC carries.
	Capabilities worlds.Capabilities `cbor:"capabilities"`
	// Features are the optional members the World and its server serve.
	Features worlds.Features `cbor:"features"`
}

// SpecOf returns the Spec of world, with the capabilities a client can use
// over the RPC.
func SpecOf(world worlds.World) Spec {
	features := world.Features()
	features.Analytics = features.Analytics && world.Analytics() != nil
	_, features.GetMany = worlds.ReadBatches(world)
	_, features.CancelMany = worlds.CancelBatches(world)
	_, features.EventsFeed = worlds.EventsFeed(world)
	capabilities := world.Capabilities()
	// The RPC has no form for what these need: an invoke call, a held
	// message, a run's workflow code, and a hook resume that is refused
	// unless it is deduplicated.
	capabilities.Invoke = false
	capabilities.ExperimentalQueueHold = false
	capabilities.DynamicWorkflowCode = false
	capabilities.ResolvedHookResume = false
	spec := Spec{
		RPCVersion:   Version,
		SpecVersion:  worlds.DeclaredSpecVersion(world),
		DeploymentID: world.DeploymentID(),
		Capabilities: capabilities,
		Features:     features,
	}
	if environments, ok := world.(worlds.Environments); ok {
		spec.Environment = environments.Environment()
	}
	return spec
}
