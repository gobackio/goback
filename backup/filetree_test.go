package backup

import (
	"bytes"
	"context"
	"errors"
	"io"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gobackio/goback/proto"

	"github.com/stretchr/testify/require"
)

// smallSplits shrinks the split bounds so a test file of a few hundred
// parts builds a tree several levels deep.
func smallSplits(t *testing.T) {
	min, avg, max := splitMin, splitAvg, splitMax
	splitMin, splitAvg, splitMax = 2, 4, 8

	t.Cleanup(func() { splitMin, splitAvg, splitMax = min, avg, max })
}

// byteParts stores one blob per byte of content and returns the parts.
func byteParts(t *testing.T, store ObjectStore, content []byte) []*proto.FilePart {
	t.Helper()

	parts := make([]*proto.FilePart, len(content))
	for i, b := range content {
		blob := proto.NewObject(&proto.Blob{Data: []byte{b, byte(i >> 8), byte(i)}[:1]})
		require.NoError(t, store.Put(context.Background(), blob))

		parts[i] = &proto.FilePart{Offset: uint64(i), Length: 1, Ref: blob.Ref()}
	}

	return parts
}

func treeFile(t *testing.T, store ObjectStore, content []byte) *proto.File {
	t.Helper()

	ref, err := PutParts(context.Background(), store, nil, byteParts(t, store, content))
	require.NoError(t, err)

	obj, err := store.Get(context.Background(), ref)
	require.NoError(t, err)

	return obj.GetFile()
}

func patterned(n int) []byte {
	data := make([]byte, n)
	for i := range data {
		data[i] = byte(i*7 + i/251)
	}

	return data
}

func TestALargeFileIsATreeThatReadsBackWhole(t *testing.T) {
	smallSplits(t)

	store := newMemStore()
	want := patterned(600)
	file := treeFile(t, store, want)

	require.Greater(t, file.GetSplitDepth(), uint32(1), "600 parts in runs of at most 8 nest")
	require.Len(t, file.GetSplitLengths(), len(file.GetSplits()))

	var got bytes.Buffer
	_, err := newFileReader(context.Background(), store, file, nil).WriteTo(&got)
	require.NoError(t, err)
	require.Equal(t, want, got.Bytes())

	parts, err := FileParts(context.Background(), store, file)
	require.NoError(t, err)
	require.Len(t, parts, len(want))
}

func TestASeekReadsTheRightBytesAnywhere(t *testing.T) {
	smallSplits(t)

	store := newMemStore()
	want := patterned(600)
	reader := newFileReader(context.Background(), store, treeFile(t, store, want), nil)

	for _, at := range []int64{599, 0, 300, 7, 8, 512, 598} {
		_, err := reader.Seek(at, io.SeekStart)
		require.NoError(t, err)

		got := make([]byte, 2)
		n, err := io.ReadFull(reader, got)
		if at == 599 {
			require.ErrorIs(t, err, io.ErrUnexpectedEOF)
		} else {
			require.NoError(t, err)
		}

		require.Equal(t, want[at:at+int64(n)], got[:n], "at %d", at)
	}
}

// fileCountingStore counts the file objects read through it.
type fileCountingStore struct {
	*memStore
	files atomic.Int32
}

func (c *fileCountingStore) Get(ctx context.Context, ref *proto.Ref) (*proto.Object, error) {
	obj, err := c.memStore.Get(ctx, ref)
	if obj.GetFile() != nil {
		c.files.Add(1)
	}

	return obj, err
}

func TestARandomReadLoadsOnlyTheBranchItIsIn(t *testing.T) {
	smallSplits(t)

	store := &fileCountingStore{memStore: newMemStore()}
	file := treeFile(t, store, patterned(600))
	store.files.Store(0)

	reader := newFileReader(context.Background(), store, file, nil)
	_, err := reader.Seek(-1, io.SeekEnd)
	require.NoError(t, err)

	_, err = reader.Read(make([]byte, 1))
	require.NoError(t, err)
	require.Equal(t, int32(file.GetSplitDepth()), store.files.Load(), "one file object per level below the root")
}

func TestAnEditEarlyInAFileKeepsMostOfItsFileObjects(t *testing.T) {
	smallSplits(t)

	store := newMemStore()
	before := patterned(600)
	after := append([]byte{0xee}, before...)

	objects := func(file *proto.File) map[string]bool {
		held := map[string]bool{}
		require.NoError(t, SubFiles(context.Background(), store, file, func(ref *proto.Ref) error {
			held[string(ref.GetHash())] = true
			return nil
		}))

		return held
	}

	was, is := objects(treeFile(t, store, before)), objects(treeFile(t, store, after))

	kept := 0
	for ref := range is {
		if was[ref] {
			kept++
		}
	}

	require.Greater(t, kept, len(is)*3/4, "only the objects around the edit change")
}

func TestAFileSplitBeforeSplitsWereMeasuredStillReads(t *testing.T) {
	store := newMemStore()
	want := patterned(20)
	parts := byteParts(t, store, want)

	first := proto.NewObject(&proto.File{Parts: parts[:12]})
	second := proto.NewObject(&proto.File{Parts: parts[12:]})
	require.NoError(t, store.Put(context.Background(), first))
	require.NoError(t, store.Put(context.Background(), second))

	file := &proto.File{Splits: []*proto.Ref{first.Ref(), second.Ref()}}
	reader := newFileReader(context.Background(), store, file, nil)

	_, err := reader.Seek(15, io.SeekStart)
	require.NoError(t, err)

	got := make([]byte, 5)
	_, err = io.ReadFull(reader, got)
	require.NoError(t, err)
	require.Equal(t, want[15:], got)
}

// distinctTree stores count parts of distinct four-byte blobs as a split
// file and returns its content, parts and ref.
func distinctTree(t *testing.T, store ObjectStore, count int) ([]byte, []*proto.FilePart, *proto.Ref) {
	t.Helper()

	var data []byte

	parts := make([]*proto.FilePart, count)
	for i := range parts {
		chunk := []byte{byte(i >> 8), byte(i), 0xa5, byte(i * 3)}

		blob := proto.NewObject(&proto.Blob{Data: chunk})
		require.NoError(t, store.Put(context.Background(), blob))

		parts[i] = &proto.FilePart{Offset: uint64(len(data)), Length: uint64(len(chunk)), Ref: blob.Ref()}
		data = append(data, chunk...)
	}

	ref, err := PutParts(context.Background(), store, nil, parts)
	require.NoError(t, err)

	return data, parts, ref
}

func TestASplitFileRestoresOverADestinationThatPartlyMatches(t *testing.T) {
	smallSplits(t)

	ctx := context.Background()
	store := newMemStore()
	data, parts, ref := distinctTree(t, store, 300)
	stat := statFor(data)
	path := filepath.Join(t.TempDir(), "vm.img")

	damaged := append([]byte(nil), data...)
	damaged[parts[1].Offset] ^= 0xff
	damaged[parts[250].Offset] ^= 0xff
	require.NoError(t, os.WriteFile(path, damaged, 0o644))

	r := &Restorer{Store: store, Verify: true}
	outcome, err := r.RestoreFile(ctx, path, stat, ref)
	require.NoError(t, err)
	require.Equal(t, OutcomeWritten, outcome)
	requireRestored(t, path, data, stat)
	require.EqualValues(t, len(data)-8, r.Stats().BytesFromDestination, "every part but the damaged ones comes from the destination")
	require.EqualValues(t, 8, r.Stats().BytesFromStore)

	outcome, err = r.RestoreFile(ctx, path, stat, ref)
	require.NoError(t, err)
	require.Equal(t, OutcomeUnchanged, outcome)
}

func TestASplitFileStreamsFromAPartReader(t *testing.T) {
	smallSplits(t)

	ctx := context.Background()
	store := &streamingStore{memStore: newMemStore()}
	data, _, ref := distinctTree(t, store.memStore, 300)
	stat := statFor(data)
	path := filepath.Join(t.TempDir(), "vm.img")

	for _, salvage := range []bool{false, true} {
		require.NoError(t, os.RemoveAll(path))

		r := &Restorer{Store: store, Salvage: salvage}
		outcome, err := r.RestoreFile(ctx, path, stat, ref)
		require.NoError(t, err)
		require.Equal(t, OutcomeWritten, outcome)
		requireRestored(t, path, data, stat)
		require.EqualValues(t, len(data), r.Stats().BytesFromStore)
	}

	for _, asked := range store.asked {
		require.LessOrEqual(t, len(asked), int(splitMax), "each call asks for parts of one sub-file object")
	}

}

func TestASalvagedSplitFileNamesEveryPartItWentWithout(t *testing.T) {
	smallSplits(t)

	for name, fsys := range map[string]WriteFS{"in place": nil, "front to back": frontToBack{LocalFS{}}} {
		t.Run(name, func(t *testing.T) {
			ctx := context.Background()
			store := newMemStore()
			data, parts, ref := distinctTree(t, store, 300)

			lost := []*proto.FilePart{parts[50], parts[51], parts[230]}
			for _, part := range lost {
				require.NoError(t, store.Delete(ctx, part.Ref))
			}

			path := filepath.Join(t.TempDir(), "vm.img")
			if fsys == nil {
				writePartial(t, path, bytes.Repeat([]byte{0xaa}, len(data)))
			}

			var holes []Hole
			r := &Restorer{Store: store, FS: fsys, Salvage: true, Verify: fsys == nil, OnHole: func(h Hole) { holes = append(holes, h) }}

			outcome, err := r.RestoreFile(ctx, path, statFor(data), ref)
			require.NoError(t, err)
			require.Equal(t, OutcomeSalvaged, outcome)

			got, err := os.ReadFile(path)
			require.NoError(t, err)
			require.True(t, bytes.Equal(zeroed(data, lost...), got), "only the missing parts are blank")

			require.Len(t, holes, len(lost))
			for i, part := range lost {
				require.EqualValues(t, part.Offset, holes[i].Offset)
				require.EqualValues(t, part.Length, holes[i].Length)
				require.True(t, part.Ref.Equal(holes[i].Ref))
			}

			require.EqualValues(t, 12, r.Stats().MissingBytes)
		})
	}
}

// overlapStore holds back the blob held until one of the blobs in wanted
// is asked for, failing it when none is within a few seconds.
type overlapStore struct {
	*memStore
	held   string
	wanted map[string]bool
	once   sync.Once
	asked  chan struct{}
}

func (s *overlapStore) Get(ctx context.Context, ref *proto.Ref) (*proto.Object, error) {
	if s.wanted[string(ref.GetHash())] {
		s.once.Do(func() { close(s.asked) })
	}

	if string(ref.GetHash()) == s.held {
		ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
		defer cancel()

		select {
		case <-s.asked:
		case <-ctx.Done():
			return nil, errors.New("the next run was not fetched while this one was")
		}
	}

	return s.memStore.Get(ctx, ref)
}

func TestASplitFileFetchesTheNextRunWhileOneIsFetched(t *testing.T) {
	smallSplits(t)

	ctx := context.Background()

	for name, fsys := range map[string]WriteFS{"in place": nil, "front to back": frontToBack{LocalFS{}}} {
		t.Run(name, func(t *testing.T) {
			store := &overlapStore{memStore: newMemStore(), wanted: map[string]bool{}, asked: make(chan struct{})}
			data, _, ref := distinctTree(t, store.memStore, 300)

			obj, err := store.memStore.Get(ctx, ref)
			require.NoError(t, err)

			var runs [][]*proto.FilePart
			require.NoError(t, walkRuns(ctx, store.memStore, ref, obj.GetFile(), false, func(run fileRun) error {
				runs = append(runs, run.parts)
				return nil
			}))
			require.Greater(t, len(runs), 2)

			store.held = string(runs[0][len(runs[0])-1].Ref.Hash)
			for _, part := range runs[1] {
				store.wanted[string(part.Ref.Hash)] = true
			}

			path := filepath.Join(t.TempDir(), "vm.img")
			stat := statFor(data)

			_, err = (&Restorer{Store: store, FS: fsys}).RestoreFile(ctx, path, stat, ref)
			require.NoError(t, err)
			requireRestored(t, path, data, stat)
		})
	}
}
