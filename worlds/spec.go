package worlds

import (
	"time"

	"github.com/fxamacker/cbor/v2"
)

// RPCVersion is the version of the RPC protocol rpc.Server serves and
// rpc.Client speaks.
const RPCVersion = 1

// Spec describes a World: what rpc.Server answers world.spec with, the
// handshake a client makes before it calls the World.
type Spec struct {
	// RPCVersion is the RPC protocol version of the server.
	RPCVersion int `cbor:"rpcVersion"`
	// SpecVersion is the spec version of the runs the World creates.
	SpecVersion int `cbor:"specVersion"`
	// DeploymentID is the World's deployment when it answered.
	DeploymentID string `cbor:"deploymentId"`
	// Environment is the environment the World's writes are attributed to
	// (Environments), or "" when it has none.
	Environment string `cbor:"environment"`
	// Capabilities are the World's capabilities that the RPC carries.
	Capabilities Capabilities `cbor:"capabilities"`
	// Features are the optional members the World and its server serve.
	Features Features `cbor:"features"`
}

// SpecOf returns the Spec of world, with the capabilities a client can use
// over the RPC.
func SpecOf(world World) Spec {
	features := world.Features()
	features.Analytics = features.Analytics && world.Analytics() != nil
	_, features.GetMany = ReadBatches(world)
	_, features.CancelMany = CancelBatches(world)
	_, features.EventsFeed = EventsFeed(world)
	capabilities := world.Capabilities()
	// The RPC has no form for what these need: an invoke call, a held
	// message, a run's workflow code, and a hook resume that is refused
	// unless it is deduplicated.
	capabilities.Invoke = false
	capabilities.ExperimentalQueueHold = false
	capabilities.DynamicWorkflowCode = false
	capabilities.ResolvedHookResume = false
	spec := Spec{
		RPCVersion:   RPCVersion,
		SpecVersion:  DeclaredSpecVersion(world),
		DeploymentID: world.DeploymentID(),
		Capabilities: capabilities,
		Features:     features,
	}
	if environments, ok := world.(Environments); ok {
		spec.Environment = environments.Environment()
	}
	return spec
}

// wireFeatures is Features as world.spec carries it.
type wireFeatures struct {
	Analytics       bool   `cbor:"analytics,omitempty"`
	SetAttributes   bool   `cbor:"setAttributes,omitempty"`
	DeleteData      bool   `cbor:"deleteData,omitempty"`
	RegionalRunIDs  bool   `cbor:"regionalRunIds,omitempty"`
	CreateBatch     bool   `cbor:"createBatch,omitempty"`
	MaxQueueDelayMs uint64 `cbor:"maxQueueDelayMs,omitempty"`
	GetMany         bool   `cbor:"getMany,omitempty"`
	CancelMany      bool   `cbor:"cancelMany,omitempty"`
	EventsFeed      bool   `cbor:"eventsFeed,omitempty"`
}

// MarshalCBOR writes f with MaxQueueDelay in milliseconds.
func (f Features) MarshalCBOR() ([]byte, error) {
	return cbor.Marshal(wireFeatures{
		Analytics:       f.Analytics,
		SetAttributes:   f.SetAttributes,
		DeleteData:      f.DeleteData,
		RegionalRunIDs:  f.RegionalRunIDs,
		CreateBatch:     f.CreateBatch,
		MaxQueueDelayMs: uint64(max(f.MaxQueueDelay.Milliseconds(), 0)),
		GetMany:         f.GetMany,
		CancelMany:      f.CancelMany,
		EventsFeed:      f.EventsFeed,
	})
}

// UnmarshalCBOR reads what MarshalCBOR writes.
func (f *Features) UnmarshalCBOR(data []byte) error {
	var wire wireFeatures
	if err := cbor.Unmarshal(data, &wire); err != nil {
		return err
	}
	*f = Features{
		Analytics:      wire.Analytics,
		SetAttributes:  wire.SetAttributes,
		DeleteData:     wire.DeleteData,
		RegionalRunIDs: wire.RegionalRunIDs,
		CreateBatch:    wire.CreateBatch,
		MaxQueueDelay:  time.Duration(wire.MaxQueueDelayMs) * time.Millisecond,
		GetMany:        wire.GetMany,
		CancelMany:     wire.CancelMany,
		EventsFeed:     wire.EventsFeed,
	}
	return nil
}
