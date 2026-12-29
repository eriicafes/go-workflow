package uuid

import "io"

type UUID [16]byte

func (UUID) String() string { return "" }

func New() UUID                                   { return UUID{} }
func NewV7() (UUID, error)                        { return UUID{}, nil }
func NewSHA1(UUID, []byte) UUID                   { return UUID{} }
func NewRandomFromReader(io.Reader) (UUID, error) { return UUID{}, nil }
func Parse(string) (UUID, error)                  { return UUID{}, nil }
