package sql

import (
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/gobackio/goback/index"
	"github.com/gobackio/goback/index/sql/ent"
	"github.com/gobackio/goback/index/sql/ent/commitrow"
	"github.com/gobackio/goback/index/sql/ent/setref"
	"github.com/gobackio/goback/proto"

	"github.com/stretchr/testify/require"
)

// stored writes a commit received at received to the store without
// indexing it.
func (f *fixture) stored(set string, root *proto.Object, received time.Time) *proto.Ref {
	f.t.Helper()

	obj := proto.NewObject(&proto.Commit{Timestamp: received.Unix(), Tree: root.Ref(), BackupSet: set, AgentId: "node-1", ReceivedAtNs: received.UnixNano()})
	require.NoError(f.t, f.store.Put(f.ctx, obj))

	return obj.Ref()
}

// history stores six commits of a set an hour apart, unindexed, covering
// changed, returning and vanishing files, directories that become files
// and back, symlinks and nested directories that come and go.
func (f *fixture) history() []*proto.Ref {
	f.t.Helper()

	link := func(name, target string) *proto.TreeNode { return f.symlink(name, target) }
	deep := func() *proto.TreeNode { return f.dir("deep", f.file("q", "q"), f.dir("deeper", f.file("r", "r"))) }
	trees := []*proto.Object{
		f.tree(f.file("a.txt", "1"), f.file("b.txt", "b"), f.dir("d", f.file("x", "x"), f.file("y", "y")), link("s", "t"), f.file("m", "m")),
		f.tree(f.file("a.txt", "2"), f.file("b.txt", "b"), f.dir("d", f.file("x", "x2"), f.file("y", "y")), f.dir("e", f.file("z", "z")), f.file("m", "m")),
		f.tree(f.file("a.txt", "1"), f.dir("d", f.file("x", "x2")), f.file("e", "e"), f.dir("m", f.file("n", "n")), link("s", "t")),
		f.tree(f.file("a.txt", "1"), f.file("b.txt", "b"), f.dir("d", f.file("x", "x"), f.file("y", "y"), deep()), f.dir("e", f.file("z", "z")), f.file("m", "m"), link("s", "t2")),
		f.tree(f.file("a.txt", "1"), f.file("b.txt", "b"), f.dir("d", f.file("x", "x"), f.file("y", "y")), f.dir("e", f.file("z", "z")), f.file("m", "m"), link("s", "t2")),
		f.tree(f.file("a.txt", "6"), f.dir("d", f.file("x", "x"), f.file("y", "y"), deep()), f.file("m", "m")),
	}

	refs := make([]*proto.Ref, len(trees))
	for i, root := range trees {
		refs[i] = f.stored("world", root, f.clock.Add(time.Duration(i+1)*time.Hour))
	}

	f.advance(7 * time.Hour)

	return refs
}

// commitsOf describes the set's commit rows in receipt order.
func (f *fixture) commitsOf() []string {
	f.t.Helper()

	rows, err := f.x.client.CommitRow.Query().Order(ent.Asc(commitrow.FieldReceivedAt)).All(f.ctx)
	require.NoError(f.t, err)

	out := make([]string, len(rows))
	for i, row := range rows {
		out[i] = fmt.Sprintf("%x at %s size %d files %d incomplete %t tombstoned %t", row.Ref[:4], row.ReceivedAt.UTC().Format(time.RFC3339Nano),
			*row.LogicalSize, *row.FileCount, row.Incomplete, row.TombstonedAt != nil)
	}

	return out
}

func (f *fixture) indexOneByOne(refs []*proto.Ref, order []int) {
	f.t.Helper()

	for _, i := range order {
		sets, err := f.x.IndexCommits(f.ctx, []*proto.Ref{refs[i]}, false)
		require.NoError(f.t, err)
		require.Equal(f.t, 1, sets[0].Indexed, "commit %d", i)
	}
}

func TestLateCommitsLeaveTheSetAsCommitsInOrderDo(t *testing.T) {
	inOrder := newFixture(t)
	start := inOrder.clock
	refs := inOrder.history()

	sets, err := inOrder.x.IndexCommits(inOrder.ctx, refs, false)
	require.NoError(t, err)
	require.Equal(t, 6, sets[0].Indexed)
	require.Zero(t, sets[0].Late)

	for _, order := range [][]int{{5, 0, 1, 2, 3, 4}, {5, 4, 3, 2, 1, 0}, {2, 5, 0, 4, 1, 3}, {0, 1, 2, 3, 5, 4}} {
		t.Run(fmt.Sprint(order), func(t *testing.T) {
			shuffled := newFixture(t)
			require.Equal(t, refs, shuffled.history())
			shuffled.indexOneByOne(refs, order)

			require.Equal(t, inOrder.rowsOf(start, nil), shuffled.rowsOf(start, nil))
			require.Equal(t, inOrder.commitsOf(), shuffled.commitsOf())
		})
	}
}

func TestLateCommitsReportedAsLate(t *testing.T) {
	f := newFixture(t)
	refs := f.history()

	f.indexOneByOne(refs, []int{5})

	sets, err := f.x.IndexCommits(f.ctx, refs[:5], false)
	require.NoError(t, err)
	require.Equal(t, 5, sets[0].Indexed)
	require.Equal(t, 5, sets[0].Late)
	require.Zero(t, sets[0].Tied)

	latest, err := f.x.LatestCommit(f.ctx, "world")
	require.NoError(t, err)
	require.Equal(t, refs[5].Hash, latest.Hash, "the newest commit stays the newest")
}

func TestRetiringAroundALateCommitMatchesCommitsInOrder(t *testing.T) {
	inOrder, late := newFixture(t), newFixture(t)
	start := inOrder.clock
	refs := inOrder.history()
	require.Equal(t, refs, late.history())

	_, err := inOrder.x.IndexCommits(inOrder.ctx, refs, false)
	require.NoError(t, err)
	late.indexOneByOne(refs, []int{0, 1, 3, 4, 5, 2})

	same := func(what string) {
		t.Helper()
		require.Equal(t, inOrder.rowsOf(start, nil), late.rowsOf(start, nil), what)
		require.Equal(t, inOrder.commitsOf(), late.commitsOf(), what)
	}

	retire := func(ref *proto.Ref) {
		t.Helper()

		for _, f := range []*fixture{inOrder, late} {
			require.NoError(t, f.x.DeleteCommit(f.ctx, ref))
			n, err := f.x.Retire(f.ctx, f.clock.Add(15*24*time.Hour))
			require.NoError(t, err)
			require.Equal(t, 1, n)
		}
	}

	retire(refs[2])
	same("after retiring the late commit")

	retire(refs[3])
	same("after retiring its neighbour")

	for _, f := range []*fixture{inOrder, late} {
		done, err := f.x.UnretireCommits(f.ctx, []*proto.Ref{refs[2], refs[3]}, false)
		require.NoError(t, err)
		require.True(t, done[0].Whole() && done[1].Whole())
	}

	same("after undoing both")
}

func TestALateCommitMissingAnObjectIsNotIndexed(t *testing.T) {
	f := newFixture(t)
	start := f.clock
	refs := f.history()

	f.indexOneByOne(refs, []int{0, 2, 3, 4, 5})
	rows, commits := f.rowsOf(start, nil), f.commitsOf()

	two := f.file("a.txt", "2").GetRef()
	f.store.mu.Lock()
	delete(f.store.objects, string(two.Hash))
	f.store.mu.Unlock()

	sets, err := f.x.IndexCommits(f.ctx, []*proto.Ref{refs[1]}, false)
	require.NoError(t, err)
	require.Zero(t, sets[0].Indexed)
	require.Equal(t, rows, f.rowsOf(start, nil))
	require.Equal(t, commits, f.commitsOf())
}

func TestALateCommitTiedWithAnotherGoesAMicrosecondAfterIt(t *testing.T) {
	f := newFixture(t)
	start := f.clock
	one, two := f.tree(f.file("a.txt", "1")), f.tree(f.file("a.txt", "2"))

	first := f.stored("world", one, start.Add(time.Hour))
	newest := f.stored("world", one, start.Add(2*time.Hour))
	tie := f.stored("world", two, start.Add(time.Hour+300*time.Nanosecond))
	f.advance(3 * time.Hour)

	f.indexOneByOne([]*proto.Ref{first, newest}, []int{0, 1})

	sets, err := f.x.IndexCommits(f.ctx, []*proto.Ref{tie}, false)
	require.NoError(t, err)
	require.Equal(t, index.IndexedSet{SetID: sets[0].SetID, Set: "world", Commits: 1, Chained: true, Oldest: start.Add(time.Hour + 300*time.Nanosecond),
		Newest: start.Add(time.Hour + 300*time.Nanosecond), Indexed: 1, Tied: 1, Late: 1}, sets[0])
	require.True(t, f.commitRow(tie).ReceivedAt.Equal(start.Add(time.Hour+time.Microsecond)))

	versions, err := f.x.FileInfo(f.ctx, "world", "a.txt", f.clock, 10)
	require.NoError(t, err)
	require.Len(t, versions, 3, "the tied commit's version lies between the two others")
}

func TestALateCommitTiedWithNoFreeMicrosecondIsNotIndexed(t *testing.T) {
	f := newFixture(t)
	start := f.clock
	one, two := f.tree(f.file("a.txt", "1")), f.tree(f.file("a.txt", "2"))

	first := f.stored("world", one, start.Add(time.Hour))
	next := f.stored("world", one, start.Add(time.Hour+time.Microsecond))
	tie := f.stored("world", two, start.Add(time.Hour+300*time.Nanosecond))
	f.advance(3 * time.Hour)

	f.indexOneByOne([]*proto.Ref{first, next}, []int{0, 1})

	sets, err := f.x.IndexCommits(f.ctx, []*proto.Ref{tie}, false)
	require.NoError(t, err)
	require.Zero(t, sets[0].Indexed)
}

func TestALateCommitRecordsWhatItReachesThroughARowNoLiveCommitHolds(t *testing.T) {
	f := newFixture(t)
	start := f.clock
	two := f.file("a.txt", "2")

	prev := f.stored("world", f.tree(f.file("a.txt", "1")), start.Add(time.Hour))
	gone := f.stored("world", f.tree(two), start.Add(2*time.Hour))
	next := f.stored("world", f.tree(f.file("a.txt", "3")), start.Add(4*time.Hour))
	late := f.stored("world", f.tree(two), start.Add(3*time.Hour))
	f.advance(5 * time.Hour)

	f.indexOneByOne([]*proto.Ref{prev, gone, next}, []int{0, 1, 2})

	require.NoError(t, f.x.client.CommitRow.Update().Where(commitrow.Ref(gone.Hash)).SetTombstonedAt(f.clock).Exec(f.ctx))
	_, err := f.x.client.SetRef.Delete().Where(setref.Ref(two.GetRef().Hash)).Exec(f.ctx)
	require.NoError(t, err)

	f.indexOneByOne([]*proto.Ref{late}, []int{0})
	require.True(t, f.references(f.ctx, two.GetRef()))
}

func TestALateVersionEndsWhereThePathsNextRowStarts(t *testing.T) {
	f := newFixture(t)
	start := f.clock
	names := map[string]string{}

	file := func(content string) *proto.TreeNode {
		node := f.file("a.txt", content)
		names[string(node.GetRef().Hash)] = content

		return node
	}

	prev := f.stored("world", f.tree(file("one")), start.Add(time.Hour))
	forgotten := f.stored("world", f.tree(file("two")), start.Add(3*time.Hour))
	next := f.stored("world", f.tree(file("two")), start.Add(5*time.Hour))
	late := f.stored("world", f.tree(file("nine")), start.Add(2*time.Hour))
	f.advance(6 * time.Hour)

	f.indexOneByOne([]*proto.Ref{prev, forgotten, next}, []int{0, 1, 2})

	_, err := f.x.client.CommitRow.Delete().Where(commitrow.Ref(forgotten.Hash)).Exec(f.ctx)
	require.NoError(t, err)

	f.indexOneByOne([]*proto.Ref{late}, []int{0})

	var files []string
	for _, row := range f.rowsOf(start, names) {
		if strings.HasPrefix(row, "file ") {
			files = append(files, strings.Join(strings.Fields(row)[4:6], " "))
		}
	}

	require.Equal(t, []string{"1..2 one", "2..3 nine", "3..- two"}, files)
}
