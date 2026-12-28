package storage

import (
	"context"
	"encoding/binary"
	"testing"

	"github.com/gobackio/goback/proto"
	"github.com/stretchr/testify/require"
	"golang.org/x/sync/semaphore"
)

// claiming is a zstd frame whose header says it decodes to size bytes.
func claiming(size uint64) *proto.Stored {
	frame := []byte{0x28, 0xb5, 0x2f, 0xfd, 0xc0, 0x00}
	frame = binary.LittleEndian.AppendUint64(frame, size)
	frame = append(frame, 0x01, 0x00, 0x00)

	return &proto.Stored{Type: proto.ObjectType_BLOB, Compression: proto.Compression_ZSTD, Data: frame}
}

func TestAServerRefusesARequestWhoseObjectsDecodeToTooMuch(t *testing.T) {
	room := semaphore.NewWeighted(DefaultDecodeBudget)

	_, _, err := received(context.Background(), room, claiming(decodedPerRequest/2+1), claiming(decodedPerRequest/2+1))
	require.ErrorIs(t, err, ErrInvalidRequest)

	require.True(t, room.TryAcquire(DefaultDecodeBudget), "a refused request holds no room")
}

func TestARequestWaitsForRoomToDecode(t *testing.T) {
	room := semaphore.NewWeighted(DefaultDecodeBudget)
	require.NoError(t, room.Acquire(context.Background(), DefaultDecodeBudget))

	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	_, _, err := received(ctx, room, claiming(1000))
	require.ErrorIs(t, err, context.Canceled)
}

func TestStoresGivenOneBudgetShareIt(t *testing.T) {
	_, err := NewDecodeBudget(MinDecodeBudget - 1)
	require.Error(t, err)

	budget, err := NewDecodeBudget(MinDecodeBudget)
	require.NoError(t, err)

	one, other, unbounded := &Store{Decoding: budget}, &Store{Decoding: budget}, &Store{}

	require.True(t, one.decoding().TryAcquire(MinDecodeBudget))
	require.False(t, other.decoding().TryAcquire(1), "the other store shares the budget the first one took")
	require.True(t, unbounded.decoding().TryAcquire(MinDecodeBudget+1), "a store without a budget shares the default")
	unbounded.decoding().Release(MinDecodeBudget + 1)
}
