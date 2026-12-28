package proto

import (
	"bytes"
	"fmt"
	"io"
	"sync"

	"github.com/klauspost/compress/zstd"
)

// maxDecoded is the most one stored payload decompresses to; a payload
// that claims or yields more fails to decode.
const maxDecoded = 256 << 20

var (
	zstdEncoder, _ = zstd.NewWriter(nil, zstd.WithEncoderLevel(zstd.SpeedFastest), zstd.WithEncoderConcurrency(1))
	zstdDecoder, _ = zstd.NewReader(nil, zstd.WithDecoderConcurrency(1), zstd.WithDecoderMaxMemory(maxDecoded))
)

// Encode compresses a payload for storage and reports the codec used; it
// stores the payload as is when compression does not make it smaller.
func Encode(payload []byte) ([]byte, Compression) {
	compressed := zstdEncoder.EncodeAll(payload, make([]byte, 0, len(payload)))
	if len(compressed) >= len(payload) {
		return payload, Compression_NONE
	}

	return compressed, Compression_ZSTD
}

// Decode reverses Encode for any supported codec.
func Decode(stored []byte, compression Compression) ([]byte, error) {
	return decode(stored, compression)
}

func decodeZstd(stored []byte) ([]byte, error) {
	return zstdDecoder.DecodeAll(stored, nil)
}

// unsized is the most a zstd payload whose header gives no size decodes to.
const unsized = 255

var streamDecoders = sync.Pool{New: func() any {
	d, _ := zstd.NewReader(nil, zstd.WithDecoderConcurrency(1), zstd.WithDecoderMaxMemory(maxDecoded))
	return d
}}

// DecodedSize is the most bytes a stored payload decodes to, as its zstd
// frame header says; Encode leaves the size out only below 256 bytes, so
// a header without one says 255. One claiming more than Decode decodes is
// refused.
func DecodedSize(stored []byte, compression Compression) (int, error) {
	switch compression {
	case Compression_NONE:
		return len(stored), nil
	case Compression_ZSTD:
		var h zstd.Header
		if err := h.Decode(stored); err != nil {
			return 0, err
		}

		if !h.HasFCS {
			return unsized, nil
		}

		if h.FrameContentSize > maxDecoded {
			return 0, fmt.Errorf("the payload decodes to %d bytes, over %d", h.FrameContentSize, maxDecoded)
		}

		return int(h.FrameContentSize), nil
	default:
		return 0, fmt.Errorf("unsupported compression %s", compression)
	}
}

// DecodeWithin is Decode for a payload that may decode to at most limit
// bytes, as DecodedSize says; it refuses one that yields more, and decodes
// no more than limit bytes to find out.
func DecodeWithin(stored []byte, compression Compression, limit int) ([]byte, error) {
	if compression != Compression_ZSTD {
		payload, err := decode(stored, compression)
		if err == nil && len(payload) > limit {
			err = fmt.Errorf("the payload decodes to more than %d bytes", limit)
		}

		return payload, err
	}

	d := streamDecoders.Get().(*zstd.Decoder)
	defer streamDecoders.Put(d)

	if err := d.Reset(bytes.NewReader(stored)); err != nil {
		return nil, err
	}

	payload, err := io.ReadAll(io.LimitReader(d, int64(limit)+1))
	if err != nil {
		return nil, err
	}

	if len(payload) > limit {
		return nil, fmt.Errorf("the payload decodes to more than %d bytes", limit)
	}

	return payload, nil
}
