package worlds

import "time"

// RemoteSpec is the answer to world.spec, the handshake a world-remote
// client makes before it calls a World served by HTTPHandler.
type RemoteSpec struct {
	// RPCVersion is the RPC protocol version of the server.
	RPCVersion int `cbor:"rpcVersion"`
	// SpecVersion is the spec version of the runs the World creates.
	SpecVersion int `cbor:"specVersion"`
	// DeploymentID is the World's deployment when the handshake was made.
	DeploymentID string `cbor:"deploymentId"`
	// Capabilities are the Workflow SDK World capabilities the World
	// implements, in the SDK's names and shapes.
	Capabilities RemoteCapabilities `cbor:"capabilities"`
	// Features names the optional parts of the RPC the server serves.
	Features RemoteFeatures `cbor:"features"`
}

// RemoteCapabilities are Workflow SDK World capabilities.
type RemoteCapabilities struct {
	HookRetention      *ActiveCapability `cbor:"hookRetention,omitempty"`
	AtomicStartHook    *ActiveCapability `cbor:"atomicStartHook,omitempty"`
	MaxConcurrency     bool              `cbor:"maxConcurrency,omitempty"`
	InBandFence        bool              `cbor:"inBandFence,omitempty"`
	HookResumeDedup    bool              `cbor:"hookResumeDedup,omitempty"`
	HookForceClaim     bool              `cbor:"hookForceClaim,omitempty"`
	DeploymentAffinity bool              `cbor:"deploymentAffinity,omitempty"`
}

// ActiveCapability is a Workflow SDK capability that can be turned off
// while declared.
type ActiveCapability struct {
	Active bool `cbor:"active"`
}

// RemoteFeatures names the optional parts of the RPC a server serves.
type RemoteFeatures struct {
	// Analytics reports that the analytics methods are served.
	Analytics bool `cbor:"analytics"`
	// Usage reports that analytics.usage.getRun is served.
	Usage bool `cbor:"usage"`
	// SetAttributes reports that runs.setAttributes stores attributes.
	SetAttributes bool `cbor:"setAttributes"`
	// DeleteData reports that runs.deleteDataMany is served.
	DeleteData bool `cbor:"deleteData"`
	// RegionalRunIDs reports that clients ask client.runs.newId for run IDs.
	RegionalRunIDs bool `cbor:"regionalRunIds"`
	// Manifest reports that client.manifest is served.
	Manifest bool `cbor:"manifest"`
	// StreamRead reports that streams are read at GET
	// <prefix>/runs/{runId}/streams/{name}.
	StreamRead bool `cbor:"streamRead"`
	// MaxQueueDelayMs is the furthest ahead in milliseconds the World's
	// queue accepts a message, or zero for no limit.
	MaxQueueDelayMs int64 `cbor:"maxQueueDelayMs"`
}

// RemoteSpecOf returns the handshake of world. manifest and streamRead report
// whether the server serves client.manifest and stream reads.
func RemoteSpecOf(world World, manifest, streamRead bool) RemoteSpec {
	capabilities := world.Capabilities()
	spec := RemoteSpec{
		RPCVersion:   RPCVersion,
		SpecVersion:  SpecVersion,
		DeploymentID: world.DeploymentID(),
		// Every go-workflow World keeps retained hooks, fences in-band
		// writes, takes forced claims and runs a run's deliveries one at a
		// time.
		Capabilities: RemoteCapabilities{
			HookRetention:      &ActiveCapability{Active: true},
			MaxConcurrency:     true,
			InBandFence:        true,
			HookForceClaim:     true,
			HookResumeDedup:    capabilities.HookResumeDedup,
			DeploymentAffinity: capabilities.DeploymentAffinity,
		},
		Features: RemoteFeatures{
			Analytics:       capabilities.Analytics && world.Analytics() != nil,
			Usage:           true,
			SetAttributes:   capabilities.SetAttributes,
			DeleteData:      capabilities.DeleteData,
			RegionalRunIDs:  capabilities.RegionalRunIDs,
			Manifest:        manifest,
			StreamRead:      streamRead,
			MaxQueueDelayMs: capabilities.MaxQueueDelay.Milliseconds(),
		},
	}
	if capabilities.StartHook {
		spec.Capabilities.AtomicStartHook = &ActiveCapability{Active: true}
	}
	return spec
}

// ClientSpec returns the ClientSpec the handshake describes.
func (s RemoteSpec) ClientSpec() ClientSpec {
	return ClientSpec{
		RPCVersion: s.RPCVersion,
		Capabilities: Capabilities{
			Analytics:          s.Features.Analytics,
			SetAttributes:      s.Features.SetAttributes,
			DeploymentAffinity: s.Capabilities.DeploymentAffinity,
			DeleteData:         s.Features.DeleteData,
			StartHook:          s.Capabilities.AtomicStartHook != nil && s.Capabilities.AtomicStartHook.Active,
			RegionalRunIDs:     s.Features.RegionalRunIDs,
			MaxQueueDelay:      time.Duration(s.Features.MaxQueueDelayMs) * time.Millisecond,
			HookResumeDedup:    s.Capabilities.HookResumeDedup,
		},
	}
}
