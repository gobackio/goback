package sql

import (
	"testing"
	"time"

	"github.com/gobackio/goback/backup"
	"github.com/gobackio/goback/index"
	"github.com/gobackio/goback/proto"

	"github.com/stretchr/testify/require"
)

// storedIn writes a commit of the set under setID, received at received,
// to the store without indexing it.
func (f *fixture) storedIn(set string, setID uint64, root *proto.Object, received time.Time) *proto.Ref {
	f.t.Helper()

	obj := proto.NewObject(&proto.Commit{Timestamp: received.Unix(), Tree: root.Ref(), BackupSet: set, AgentId: "node-1",
		ReceivedAtNs: received.UnixNano(), SetId: setID})
	require.NoError(f.t, f.store.Put(f.ctx, obj))

	return obj.Ref()
}

// deletedSet indexes three commits of set 9 and deletes the set, so its
// commits are tombstoned and its rows gone.
func (f *fixture) deletedSet() []*proto.Ref {
	f.t.Helper()

	var refs []*proto.Ref
	for i, content := range []string{"one", "two", "three"} {
		refs = append(refs, f.storedIn("world", 9, f.tree(f.file("a.txt", content)), f.clock.Add(time.Duration(i+1)*time.Hour)))
	}

	f.advance(4 * time.Hour)

	_, err := f.x.IndexCommits(f.ctx, refs, false)
	require.NoError(f.t, err)

	require.NoError(f.t, f.x.DeleteSet(f.ctx, "world", false))
	f.advance(15 * 24 * time.Hour)
	_, err = f.x.Retire(f.ctx, f.clock)
	require.NoError(f.t, err)
	require.Equal(f.t, index.SetDeleted, f.setState(f.x, "world"))

	return refs
}

// takeBack has the store take back the commits' tombstones, as a session
// writing them again does.
func (f *fixture) takeBack(refs ...*proto.Ref) {
	f.store.mu.Lock()
	defer f.store.mu.Unlock()

	for _, ref := range refs {
		f.store.revived[string(ref.Hash)] = struct{}{}
	}
}

func (f *fixture) listing(at time.Time) []string {
	f.t.Helper()

	entries, err := f.x.ReadDir(f.ctx, "world", "", at)
	require.NoError(f.t, err)

	var out []string
	for _, e := range entries {
		obj, err := f.store.Get(f.ctx, e.GetRef())
		require.NoError(f.t, err)
		out = append(out, string(e.GetStat().GetName())+" "+string(obj.GetFile().GetInline()))
	}

	return out
}

func TestIndexCommitsReopensADeletedSetWithTheCommitsTheStoreTookBack(t *testing.T) {
	f := newFixture(t)
	refs := f.deletedSet()

	f.takeBack(refs[0], refs[1])

	planned, err := f.x.IndexCommits(f.ctx, refs[:2], true)
	require.NoError(t, err)
	require.True(t, planned[0].Reopened)
	require.Equal(t, index.SetDeleted, f.setState(f.x, "world"), "a dry run changes nothing")
	require.True(t, f.deleted(f.x, refs[0]))

	sets, err := f.x.IndexCommits(f.ctx, refs[:2], false)
	require.NoError(t, err)
	require.Equal(t, int64(9), sets[0].SetID)
	require.True(t, sets[0].Reopened)
	require.Equal(t, 2, sets[0].Indexed)

	s, err := f.x.client.Set.Get(f.ctx, 9)
	require.NoError(t, err)
	require.Equal(t, index.SetActive, string(s.State))
	require.True(t, s.RetentionPaused)

	require.Equal(t, []string{"a.txt two"}, f.listing(f.clock), "the newest commit taken back is the set's newest")
	require.False(t, f.deleted(f.x, refs[0]))

	_, err = f.x.IndexCommits(f.ctx, refs[2:], false)
	require.ErrorIs(t, err, backup.ErrTombstoned, "a commit whose tombstone stands stays refused")

	f.advance(time.Hour)
	next := f.storedIn("world", 9, f.tree(f.file("a.txt", "four")), f.clock)

	sets, err = f.x.IndexCommits(f.ctx, []*proto.Ref{next}, false)
	require.NoError(t, err)
	require.False(t, sets[0].Reopened)
	require.Equal(t, 1, sets[0].Indexed)
	require.Equal(t, []string{"a.txt four"}, f.listing(f.clock))

	commits, err := f.x.CommitInfo(f.ctx, "world", f.clock, 10)
	require.NoError(t, err)
	require.Len(t, commits, 3)
}

func TestIndexCommitsTakesBackARetiredCommitOfALiveSet(t *testing.T) {
	f := newFixture(t)

	var refs []*proto.Ref
	for i, content := range []string{"one", "two", "three"} {
		refs = append(refs, f.stored("world", f.tree(f.file("a.txt", content)), f.clock.Add(time.Duration(i+1)*time.Hour)))
	}

	f.advance(4 * time.Hour)

	_, err := f.x.IndexCommits(f.ctx, refs, false)
	require.NoError(t, err)
	require.NoError(t, f.x.DeleteCommit(f.ctx, refs[1]))
	_, err = f.x.Retire(f.ctx, f.clock.Add(15*24*time.Hour))
	require.NoError(t, err)
	require.Equal(t, []string{"a.txt three"}, f.listing(f.clock))

	_, err = f.x.IndexCommits(f.ctx, refs[1:2], false)
	require.ErrorIs(t, err, backup.ErrTombstoned)

	f.takeBack(refs[1])

	sets, err := f.x.IndexCommits(f.ctx, refs[1:2], false)
	require.NoError(t, err)
	require.Equal(t, 1, sets[0].Late)
	require.Nil(t, f.commitRow(refs[1]).TombstonedAt)
	require.Equal(t, []string{"a.txt two"}, f.listing(f.commitRow(refs[1]).ReceivedAt))
}

func TestADeletedSetDoesNotReopenUnderANameAnotherSetTook(t *testing.T) {
	f := newFixture(t)
	refs := f.deletedSet()

	f.commit("world", f.tree(f.file("a.txt", "new")), false)
	f.takeBack(refs[0])

	_, err := f.x.IndexCommits(f.ctx, refs[:1], false)
	require.Error(t, err)

	s, err := f.x.client.Set.Get(f.ctx, 9)
	require.NoError(t, err)
	require.Equal(t, index.SetDeleted, string(s.State))
	require.True(t, f.deleted(f.x, refs[0]), "the refused commit keeps its tombstone")
}
