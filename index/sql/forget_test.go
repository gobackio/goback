package sql

import (
	"testing"
	"time"

	"github.com/gobackio/goback/backup"
	"github.com/gobackio/goback/index"
	"github.com/gobackio/goback/index/sql/ent/commitrow"
	"github.com/gobackio/goback/proto"

	"github.com/stretchr/testify/require"
)

func (f *fixture) hasRow(ref *proto.Ref) bool {
	f.t.Helper()

	found, err := f.x.client.CommitRow.Query().Where(commitrow.Ref(ref.Hash)).Exist(f.ctx)
	require.NoError(f.t, err)

	return found
}

func (f *fixture) forgetCollected(before time.Time) int {
	f.t.Helper()

	n, err := f.x.ForgetCollected(f.ctx, before)
	require.NoError(f.t, err)

	return n
}

func TestForgetCollectedDropsOnlyTheCommitsTheStoreNoLongerHolds(t *testing.T) {
	f := newFixture(t)
	retired, _, _ := retiredHistory(t, f)
	held, gone := retired[0], retired[1]
	f.forget(gone)
	require.NoError(t, f.x.client.CommitRow.Update().Where(commitrow.Ref(held.Hash)).ClearPresence().Exec(f.ctx))

	require.Equal(t, 1, f.forgetCollected(f.clock.Add(30*24*time.Hour)))
	require.False(t, f.hasRow(gone))
	require.True(t, f.hasRow(held))
	require.True(t, f.deleted(f.x, gone))

	states, err := f.x.RetiredCommits(f.ctx, retired)
	require.NoError(t, err)
	require.Len(t, states, 1)
	require.Equal(t, index.RetiredHeld, states[0].State)

	require.ErrorIs(t, f.x.DeleteCommit(f.ctx, gone), backup.ErrNotFound)

	require.Zero(t, f.forgetCollected(f.clock.Add(30*24*time.Hour)))
}

func TestForgetCollectedKeepsCommitsTombstonedSinceTheCutoff(t *testing.T) {
	f := newFixture(t)
	retired, _, _ := retiredHistory(t, f)
	f.forget(retired[1])
	at := *f.commitRow(retired[1]).TombstonedAt

	require.Zero(t, f.forgetCollected(at))
	require.Equal(t, 1, f.forgetCollected(at.Add(time.Second)))
}

func TestForgetCollectedKeepsCommitsAPendingPruneCovers(t *testing.T) {
	f := newFixture(t)
	retired, _, _ := retiredHistory(t, f)
	f.forget(retired[1])
	at := *f.commitRow(retired[1]).TombstonedAt
	setID := f.setID("world")

	require.NoError(t, f.x.client.Set.UpdateOneID(setID).SetPrunePendingSince(at).Exec(f.ctx))
	require.Zero(t, f.forgetCollected(at.Add(time.Hour)))
	require.True(t, f.hasRow(retired[1]))

	require.NoError(t, f.x.client.Set.UpdateOneID(setID).ClearPrunePendingSince().Exec(f.ctx))
	require.Equal(t, 1, f.forgetCollected(at.Add(time.Hour)))
}

func TestForgetCollectedKeepsTheCommitCarryingThePresenceFilter(t *testing.T) {
	f := newFixture(t)
	retired, _, _ := retiredHistory(t, f)
	f.forget(retired[0])
	require.NotEmpty(t, f.commitRow(retired[0]).Presence, "its set has built no filter since")

	require.Zero(t, f.forgetCollected(f.clock.Add(30*24*time.Hour)))
	require.True(t, f.hasRow(retired[0]))
}

func TestForgetCollectedKeepsTheSetsNewestCommit(t *testing.T) {
	f := newFixture(t)
	trashNewest(t, f)

	n, err := f.x.Retire(f.ctx, f.clock)
	require.NoError(t, err)
	require.Equal(t, 1, n)

	newest, err := newestCommit(f.ctx, f.x.client, f.setID("world"))
	require.NoError(t, err)
	require.NotNil(t, newest.TombstonedAt)

	f.forget(&proto.Ref{Hash: newest.Ref})
	require.Zero(t, f.forgetCollected(f.clock.Add(time.Hour)))
	require.True(t, f.hasRow(&proto.Ref{Hash: newest.Ref}))
}
