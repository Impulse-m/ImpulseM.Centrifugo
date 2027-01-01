package proxy

import (
	"fmt"

	"google.golang.org/grpc/encoding"
	"google.golang.org/grpc/mem"
)

var _ encoding.CodecV2 = bytesCodec{}

// bytesCodec is a gRPC codec which passes message bytes through untouched. The registry forwards
// client payloads as they are, so it neither parses nor encodes them.
type bytesCodec struct{}

// Name returns the codec name. Registry targets are protobuf services, so the name is proto.
func (bytesCodec) Name() string {
	return "proto"
}

// Marshal returns the bytes of v, which is a []byte or a *[]byte. They are not copied, so the
// caller must not change them while the call runs.
func (bytesCodec) Marshal(v any) (mem.BufferSlice, error) {
	switch msg := v.(type) {
	case []byte:
		return mem.BufferSlice{mem.SliceBuffer(msg)}, nil
	case *[]byte:
		if msg == nil {
			return nil, nil
		}
		return mem.BufferSlice{mem.SliceBuffer(*msg)}, nil
	}
	return nil, fmt.Errorf("bytes codec: cannot marshal %T", v)
}

// Unmarshal sets v, which must be a *[]byte, to a copy of data. gRPC frees data when Unmarshal
// returns, so the one copy is needed, and the caller owns it.
func (bytesCodec) Unmarshal(data mem.BufferSlice, v any) error {
	msg, ok := v.(*[]byte)
	if !ok {
		return fmt.Errorf("bytes codec: cannot unmarshal into %T", v)
	}
	*msg = data.Materialize()
	return nil
}
