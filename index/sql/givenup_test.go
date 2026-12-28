package sql

import (
	"testing"
	"time"

	"github.com/gobackio/goback/backup/retention"
	"github.com/gobackio/goback/index/sql/ent/commitrow"
	"github.com/stretchr/testify/require"
)

func TestACommitWhoseTombstoneWentOutBeforeARunStoppedIsNotKeptAgain(t *testing.T) {
	f := newFixture(t)

	gone := f.commit("world", f.tree(f.file("a.txt", "one")), false)
	require.NoError(t, f.x.SetPolicy(f.ctx, "world", &retention.Policy{KeepLast: 1}))
	f.advance(time.Hour)
	f.commit("world", f.tree(f.file("a.txt", "two")), false)

	due, err := f.x.client.CommitRow.Query().Where(commitrow.Ref(gone.Hash)).WithSet().All(f.ctx)
	require.NoError(t, err)

	written, err := f.x.writeTombstones(f.ctx, due, f.clock, nil)
	require.NoError(t, err)
	require.Len(t, written, 1)
	require.True(t, f.store.tombstoned(gone))

	require.NoError(t, f.x.SetPolicy(f.ctx, "world", &retention.Policy{KeepLast: 100}))
	require.NotNil(t, f.commitRow(gone).ExpiresAt)

	f.advance(time.Hour)
	_, err = f.x.Retire(f.ctx, f.clock)
	require.NoError(t, err)
	require.NotNil(t, f.commitRow(gone).TombstonedAt)
}

func TestARetirementFinishesACommitAnEarlierEvaluationKeptAfterItsTombstoneWentOut(t *testing.T) {
	f := newFixture(t)

	gone := f.commit("world", f.tree(f.file("a.txt", "one")), false)
	require.NoError(t, f.x.SetPolicy(f.ctx, "world", &retention.Policy{KeepLast: 1}))
	f.advance(time.Hour)
	f.commit("world", f.tree(f.file("a.txt", "two")), false)

	due, err := f.x.client.CommitRow.Query().Where(commitrow.Ref(gone.Hash)).WithSet().All(f.ctx)
	require.NoError(t, err)

	_, err = f.x.writeTombstones(f.ctx, due, f.clock, nil)
	require.NoError(t, err)

	require.NoError(t, f.x.client.CommitRow.Update().Where(commitrow.Ref(gone.Hash)).SetRetainedBy("last").ClearRetireAt().
		ClearRetirePolicy().ClearExpiresAt().Exec(f.ctx))

	require.NoError(t, f.x.SetPolicy(f.ctx, "world", &retention.Policy{KeepLast: 100}))
	f.advance(time.Hour)
	_, err = f.x.Retire(f.ctx, f.clock)
	require.NoError(t, err)
	require.NotNil(t, f.commitRow(gone).TombstonedAt)
}
