package backup

import (
	"bytes"
	"context"
	"io"
	"os"
	"path/filepath"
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
	require.Len(t, r.(*fileReader).parts, 1, "the reader holds one run of parts")
}

// firstBlobStore counts the file objects read from it, and how many of
// them were read before the first blob.
type firstBlobStore struct {
	*memStore
	files, before atomic.Int64
}

func (s *firstBlobStore) Get(ctx context.Context, ref *proto.Ref) (*proto.Object, error) {
	obj, err := s.memStore.Get(ctx, ref)

	switch {
	case obj.GetFile() != nil:
		s.files.Add(1)
	case obj.GetBlob() != nil:
		s.before.CompareAndSwap(0, s.files.Load())
	}

	return obj, err
}

func TestRestoringASplitFileHoldsOneRunOfItsPartsAtATime(t *testing.T) {
	ctx := context.Background()

	for name, fsys := range map[string]WriteFS{"in place": nil, "front to back": frontToBack{LocalFS{}}} {
		t.Run(name, func(t *testing.T) {
			store := &firstBlobStore{memStore: newMemStore()}
			file, length := repeated(t, store.memStore, 64, 3)
			want := bytes.Repeat([]byte("x"), int(length))
			path := filepath.Join(t.TempDir(), "disk.img")

			var got []byte
			if fsys == nil {
				var err error
				got, err = (&Restorer{Store: store}).ReadFile(ctx, statFor(want), file.Ref())
				require.NoError(t, err)
			} else {
				_, err := (&Restorer{Store: store, FS: fsys}).RestoreFile(ctx, path, statFor(want), file.Ref())
				require.NoError(t, err)

				got, err = os.ReadFile(path)
				require.NoError(t, err)
			}

			require.True(t, bytes.Equal(want, got))
			require.Less(t, store.before.Load(), store.files.Load(), "the first part is written before the last file object is read")
		})
	}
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

// withinStore is a store that streams parts, recording the limit each
// was asked within.
type withinStore struct {
	*memStore
	limits []int
}

func (w *withinStore) ReadParts(ctx context.Context, file *proto.Ref, skip []int, within func(int) int, fn func(int, *proto.Object) error) error {
	obj, err := w.Get(ctx, file)
	if err != nil {
		return err
	}

	for i, part := range obj.GetFile().GetParts() {
		if slices.Contains(skip, i) {
			continue
		}

		w.limits = append(w.limits, within(i))

		blob, err := w.Get(ctx, part.Ref)
		if err != nil {
			return err
		}

		if err := fn(i, blob); err != nil {
			return err
		}
	}

	return nil
}

func TestAReadFetchesEachBlobWithinItsPartsLength(t *testing.T) {
	ctx := context.Background()
	store := &withinStore{memStore: newMemStore()}

	blob := proto.NewObject(&proto.Blob{Data: bytes.Repeat([]byte("x"), 1000)})
	require.NoError(t, store.Put(ctx, blob))

	file := proto.NewObject(&proto.File{Parts: []*proto.FilePart{{Offset: 0, Length: 1000, Ref: blob.Ref()}}})
	require.NoError(t, store.Put(ctx, file))

	r, err := NewBackupReader(store).ReadFile(ctx, file.Ref())
	require.NoError(t, err)

	_, err = io.Copy(io.Discard, r)
	require.NoError(t, err)

	encoded, err := blob.Canonical()
	require.NoError(t, err)
	require.Equal(t, []int{len(encoded)}, store.limits, "a blob decodes to exactly its part's length")
}
