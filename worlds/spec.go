package worlds

import (
	"time"

	"github.com/fxamacker/cbor/v2"
)

// RPCVersion is the version of the RPC protocol HTTPHandler serves and the
// HTTP client speaks.
const RPCVersion = 1

// Spec describes a World: what HTTPHandler answers world.spec with, the
// handshake a client makes before it calls the World.
type Spec struct {
	// RPCVersion is the RPC protocol version of the server.
	RPCVersion int `cbor:"rpcVersion"`
	// SpecVersion is the spec version of the runs the World creates.
	SpecVersion int `cbor:"specVersion"`
	// DeploymentID is the World's deployment when it answered.
	DeploymentID string `cbor:"deploymentId"`
	// Capabilities are the World's capabilities.
	Capabilities Capabilities `cbor:"capabilities"`
	// Features are the optional members the World and its server serve.
	Features Features `cbor:"features"`
}

// SpecOf returns the Spec of world, as a server of no manifest and no
// stream reads reports it.
func SpecOf(world World) Spec {
	features := world.Features()
	features.Analytics = features.Analytics && world.Analytics() != nil
	features.Usage = true
	return Spec{
		RPCVersion:   RPCVersion,
		SpecVersion:  MintedSpecVersion(world.Capabilities()),
		DeploymentID: world.DeploymentID(),
		Capabilities: world.Capabilities(),
		Features:     features,
	}
}

// wireFeatures is Features as world.spec carries it.
type wireFeatures struct {
	Analytics       bool   `cbor:"analytics,omitempty"`
	SetAttributes   bool   `cbor:"setAttributes,omitempty"`
	DeleteData      bool   `cbor:"deleteData,omitempty"`
	RegionalRunIDs  bool   `cbor:"regionalRunIds,omitempty"`
	CreateBatch     bool   `cbor:"createBatch,omitempty"`
	MaxQueueDelayMs uint64 `cbor:"maxQueueDelayMs,omitempty"`
	Manifest        bool   `cbor:"manifest,omitempty"`
	StreamRead      bool   `cbor:"streamRead,omitempty"`
	Usage           bool   `cbor:"usage,omitempty"`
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
		Manifest:        f.Manifest,
		StreamRead:      f.StreamRead,
		Usage:           f.Usage,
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
		Manifest:       wire.Manifest,
		StreamRead:     wire.StreamRead,
		Usage:          wire.Usage,
	}
	return nil
}
