package rpc

// frameHeader is the meta of a frame that carries no chunks.
type frameHeader struct {
	Type  string     `cbor:"type"`
	Error *wireError `cbor:"error,omitempty"`
}
