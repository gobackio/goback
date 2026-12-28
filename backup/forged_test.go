package backup

import (
	"bytes"
	"context"
	"io"
	"slices"
	"sync/atomic"
	"testing"

	"github.com/gobackio/goback/proto"

	"github.com/stretchr/testify/require"
)

func TestAFilePartLongerThanABlobCanBeIsRefused(t *testing.T) {
	ctx := context.Background()
	store := newMemStore()

	blob := proto.NewObject(&proto.Blob{Data: []byte("chunk")})
	require.NoError(t, store.Put(ctx, blob))

	forged := proto.NewObject(&proto.File{Parts: []*proto.FilePart{{Offset: 0, Length: proto.MaxDecoded + 1, Ref: blob.Ref()}}})
	require.NoError(t, store.Put(ctx, forged))

	split := proto.NewObject(&proto.File{Splits: []*proto.Ref{forged.Ref()}})
	require.NoError(t, store.Put(ctx, split))

	_, err := FileParts(ctx, store, split.GetFile())
	require.Error(t, err)

	r, err := NewBackupReader(store).ReadFile(ctx, forged.Ref())
	require.NoError(t, err)

	_, err = r.Seek(0, io.SeekEnd)
	require.Error(t, err)
}

func TestAnExtendedAttributeOverTheMetadataBoundIsRefused(t *testing.T) {
	ctx := context.Background()
	store := newMemStore()

	hole := proto.NewObject(&proto.File{Parts: []*proto.FilePart{{Offset: 0, Length: metadataMax + 1, Hole: metadataMax + 1}}})
	require.NoError(t, store.Put(ctx, hole))

	_, err := (&Restorer{Store: store}).sharedContent(ctx, hole.Ref())
	require.Error(t, err)
}

// repeated puts a file of one byte repeated through levels of file objects
// that each split into fanout copies of the level below, and returns it
// with its length.
func repeated(t *testing.T, store *memStore, fanout, levels int) (*proto.Object, uint64) {
	t.Helper()

	ctx := context.Background()

	blob := proto.NewObject(&proto.Blob{Data: []byte("x")})
	require.NoError(t, store.Put(ctx, blob))

	file := proto.NewObject(&proto.File{Parts: []*proto.FilePart{{Offset: 0, Length: 1, Ref: blob.Ref()}}})
	require.NoError(t, store.Put(ctx, file))

	length := uint64(1)

	for level := 1; level <= levels; level++ {
		file = proto.NewObject(&proto.File{
			SplitDepth:   uint32(level),
			Splits:       slices.Repeat([]*proto.Ref{file.Ref()}, fanout),
			SplitLengths: slices.Repeat([]uint64{length}, fanout),
		})
		require.NoError(t, store.Put(ctx, file))

		length *= uint64(fanout)
	}

	return file, length
}

func TestReadingASplitFileHoldsOneRunOfItsPartsAtATime(t *testing.T) {
	ctx := context.Background()
	store := newMemStore()

	file, length := repeated(t, store, 64, 3)

	r, err := NewBackupReader(store).ReadFile(ctx, file.Ref())
	require.NoError(t, err)

	var out bytes.Buffer
	n, err := io.Copy(&out, r)
	require.NoError(t, err)
	require.Equal(t, int64(length), n)
	require.Equal(t, bytes.Repeat([]byte("x"), int(length)), out.Bytes())
	require.Nil(t, r.(*fileReader).all, "the reader never gathers every part")
}

// countedGets is a store that counts the objects read from it.
type countedGets struct {
	*memStore
	gets atomic.Int64
}

func (c *countedGets) Get(ctx context.Context, ref *proto.Ref) (*proto.Object, error) {
	c.gets.Add(1)
	return c.memStore.Get(ctx, ref)
}

func TestGatheringAFilesBlobsReadsEachFileObjectOnce(t *testing.T) {
	store := &countedGets{memStore: newMemStore()}
	file, _ := repeated(t, store.memStore, 64, 3)

	var parts int
	require.NoError(t, blobParts(context.Background(), store, file.GetFile(), func(p []*proto.FilePart) { parts += len(p) }))
	require.Equal(t, 1, parts)
	require.Equal(t, int64(3), store.gets.Load())
}

func TestASplitFileDeeperThanTheBoundIsRefused(t *testing.T) {
	store := newMemStore()

	file, _ := repeated(t, store, 1, maxSplitDepth+1)
	_, err := FileParts(context.Background(), store, file.GetFile())
	require.Error(t, err)

	file, _ = repeated(t, store, 1, maxSplitDepth)
	_, err = FileParts(context.Background(), store, file.GetFile())
	require.NoError(t, err)
}
