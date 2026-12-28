package backup

import (
	"context"
	"io"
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
