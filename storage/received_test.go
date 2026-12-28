package storage

import (
	"context"
	"encoding/binary"
	"testing"

	"github.com/gobackio/goback/proto"
	"github.com/stretchr/testify/require"
)

// claiming is a zstd frame whose header says it decodes to size bytes.
func claiming(size uint64) *proto.Stored {
	frame := []byte{0x28, 0xb5, 0x2f, 0xfd, 0xc0, 0x00}
	frame = binary.LittleEndian.AppendUint64(frame, size)
	frame = append(frame, 0x01, 0x00, 0x00)

	return &proto.Stored{Type: proto.ObjectType_BLOB, Compression: proto.Compression_ZSTD, Data: frame}
}

func TestAServerRefusesARequestWhoseObjectsDecodeToTooMuch(t *testing.T) {
	_, _, err := received(context.Background(), claiming(decodedPerRequest/2+1), claiming(decodedPerRequest/2+1))
	require.ErrorIs(t, err, ErrInvalidRequest)

	require.True(t, decoding.TryAcquire(4*decodedPerRequest), "a refused request holds no room")
	decoding.Release(4 * decodedPerRequest)
}

func TestARequestWaitsForRoomToDecode(t *testing.T) {
	require.NoError(t, decoding.Acquire(context.Background(), 4*decodedPerRequest))
	defer decoding.Release(4 * decodedPerRequest)

	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	_, _, err := received(ctx, claiming(1000))
	require.ErrorIs(t, err, context.Canceled)
}
