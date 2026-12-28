package pack

import (
	"context"
	"crypto/rand"
	"errors"
	"testing"

	"github.com/gobackio/goback/proto"
	"github.com/stretchr/testify/require"
)

type keepsArchiveRows struct{ ArchiveIndex }

func (keepsArchiveRows) DeleteArchives([]string) error {
	return errors.New("the index refused the delete")
}

func smallBlobs(t *testing.T, n int) []*proto.Object {
	out := make([]*proto.Object, n)
	for i := range out {
		data := make([]byte, 100)
		_, err := rand.Read(data)
		require.NoError(t, err)
		out[i] = proto.NewObject(&proto.Blob{Data: data})
	}

	return out
}

func putInThrees(t *testing.T, store *PackStorage, objects []*proto.Object) {
	for i := 0; i < len(objects); i += 3 {
		for _, object := range objects[i:min(i+3, len(objects))] {
			require.NoError(t, store.Put(context.Background(), object))
		}

		require.NoError(t, store.Flush())
	}
}

func TestACompactionTakesNoCopyFromTheRowsOfAnotherProcesssRetiredArchives(t *testing.T) {
	ctx := context.Background()
	config := WithCompaction(CompactionConfig{Small: 64 << 10, Batch: 64 << 20, MinimumCandidates: 10})
	base := t.TempDir()
	index := NewInMemoryIndex()

	writer := newTestStore(t, base, WithArchiveIndex(index), config)
	objects := smallBlobs(t, 60)
	putInThrees(t, writer, objects)
	require.NoError(t, writer.Close())

	server := newTestStore(t, base, WithArchiveIndex(index), config)

	job := newTestStore(t, base, WithArchiveIndex(keepsArchiveRows{index}), config)
	report, err := job.Compact(ctx)
	require.NoError(t, err)
	require.Positive(t, report.Rewritten)
	require.NoError(t, job.Close())

	putInThrees(t, server, smallBlobs(t, 36))

	_, err = server.Compact(ctx)
	require.NoError(t, err)
	require.NoError(t, server.Close())

	fresh := newTestStore(t, base, WithArchiveIndex(index), config)
	defer fresh.Close()

	for _, object := range objects {
		_, err := fresh.Get(ctx, object.Ref())
		require.NoError(t, err)
	}
}

func TestACompactionStopsWhileTheRowsOfRetiredArchivesStay(t *testing.T) {
	ctx := context.Background()
	config := WithCompaction(CompactionConfig{Small: 64 << 10, Batch: 64 << 20, MinimumCandidates: 10})
	base := t.TempDir()

	store := newTestStore(t, base, WithArchiveIndex(keepsArchiveRows{NewInMemoryIndex()}), config)
	defer store.Close()

	putInThrees(t, store, smallBlobs(t, 60))

	report, err := store.Compact(ctx)
	require.NoError(t, err)
	require.Positive(t, report.Rewritten)

	putInThrees(t, store, smallBlobs(t, 36))

	_, err = store.Compact(ctx)
	require.Error(t, err)
}
