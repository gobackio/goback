package proto

import (
	"bytes"
	"crypto/rand"
	"encoding/binary"
	"runtime"
	"testing"

	"github.com/klauspost/compress/zstd"
	"github.com/stretchr/testify/require"
)

func TestAFrameClaimingTooMuchContentFailsToDecode(t *testing.T) {
	// a zstd frame with a 1 KiB window, an eight-byte content size and a
	// single empty raw block
	frame := []byte{0x28, 0xb5, 0x2f, 0xfd, 0xc0, 0x00}
	frame = binary.LittleEndian.AppendUint64(frame, 1<<30)
	frame = append(frame, 0x01, 0x00, 0x00)

	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)

	_, err := Decode(frame, Compression_ZSTD)
	require.Error(t, err)

	runtime.ReadMemStats(&after)
	require.Less(t, after.TotalAlloc-before.TotalAlloc, uint64(64<<20), "decoding allocated what the frame claims")
}

func TestAnEncodedPayloadSaysWhatItDecodesTo(t *testing.T) {
	random := make([]byte, 1<<20)
	_, err := rand.Read(random)
	require.NoError(t, err)

	for _, payload := range [][]byte{nil, []byte("small"), bytes.Repeat([]byte("a"), 100), random, make([]byte, 1<<20)} {
		stored, compression := Encode(payload)

		size, err := DecodedSize(stored, compression)
		require.NoError(t, err)
		require.GreaterOrEqual(t, size, len(payload))

		decoded, err := DecodeWithin(stored, compression, size)
		require.NoError(t, err)
		require.True(t, bytes.Equal(payload, decoded))
	}
}

func TestAPayloadThatDecodesToMoreThanItSaysIsRefusedEarly(t *testing.T) {
	small, compression := Encode(bytes.Repeat([]byte("a"), 1000))
	require.Equal(t, Compression_ZSTD, compression)

	bomb, _ := Encode(make([]byte, 64<<20))
	stored := append(bytes.Clone(small), bomb...)

	size, err := DecodedSize(stored, Compression_ZSTD)
	require.NoError(t, err)
	require.Equal(t, 1000, size)

	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)

	_, err = DecodeWithin(stored, Compression_ZSTD, size)
	require.Error(t, err)

	runtime.ReadMemStats(&after)
	require.Less(t, after.TotalAlloc-before.TotalAlloc, uint64(32<<20), "decoding went on past the size the payload claimed")
}

func TestAPayloadWhoseHeaderGivesNoSizeDecodesToAFewBytesAtMost(t *testing.T) {
	var buf bytes.Buffer
	w, err := zstd.NewWriter(&buf)
	require.NoError(t, err)
	_, err = w.Write(make([]byte, 1<<20))
	require.NoError(t, err)
	require.NoError(t, w.Close())

	size, err := DecodedSize(buf.Bytes(), Compression_ZSTD)
	require.NoError(t, err)
	require.Less(t, size, 256)

	_, err = DecodeWithin(buf.Bytes(), Compression_ZSTD, size)
	require.Error(t, err)
}
