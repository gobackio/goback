package sql

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/gobackio/goback/backup"
	"github.com/gobackio/goback/index/sql/ent"
	"github.com/gobackio/goback/index/sql/ent/commitrow"
	"github.com/gobackio/goback/index/sql/ent/file"
	"github.com/gobackio/goback/index/sql/ent/tree"
	"github.com/gobackio/goback/proto"
	"github.com/gobackio/goback/telemetry/laps"
)

// errNoFreeMicrosecond is a late commit received in the same microsecond
// as another commit of its set, with the next one taken too.
var errNoFreeMicrosecond = errors.New("no free microsecond after the commit received at the same time")

// latePlan is what planning a late commit read from the store: when it
// was received, the objects its walk read and the refs it found held.
type latePlan struct {
	received time.Time
	read     readTrees
	held     map[string]bool
}

// planLate plans a late commit through the index's client and checks the
// store holds everything the commit makes readable, answering
// backup.ErrNotFound when it lacks one.
func (x *Index) planLate(ctx context.Context, commit *proto.Commit, received time.Time, setID int64) (*latePlan, error) {
	lp := &latePlan{received: received, read: readTrees{}, held: map[string]bool{}}

	s, err := x.spliceLate(ctx, x.client, recordTrees{x.reads(), lp.read}, commit, received, setID)
	if err != nil {
		return nil, err
	}

	refs := make([]*proto.Ref, len(s.refs.refs))
	for i, hash := range s.refs.refs {
		refs[i] = &proto.Ref{Hash: hash}
	}

	held, err := backup.HasAll(ctx, x.reads(), refs)
	if err != nil {
		return nil, err
	}

	for i, ok := range held {
		if !ok {
			return nil, fmt.Errorf("%w: %x", backup.ErrNotFound, refs[i].Hash)
		}

		lp.held[string(refs[i].Hash)] = true
	}

	return lp, nil
}

// lateSplice places a commit received before its set's newest on the
// set's timeline at its receipt time: each row valid then that the commit
// does not hold is cut around the commit, up to the next commit, and the
// commit's own versions fill the cut. A path whose row valid at the commit
// holds the commit's content and a live commit is left as it is, a
// directory with all below it.
type lateSplice struct {
	c     *ent.Client
	setID int64

	// at is when the commit goes on the timeline and next when the set's
	// next commit was received; livePrev and liveNext are the live commits
	// closest to at on either side, nil for none
	at, next           time.Time
	tied               bool
	livePrev, liveNext *time.Time

	// refs reads the store and gathers what the commit makes readable
	refs *treeDiff

	cutFiles, cutTrees cuts
	files              []lateFile
	trees              []lateTree
}

// span is the validity of a files or trees row.
type span struct {
	id    int
	from  time.Time
	until *time.Time
}

func (sp span) holds(t time.Time) bool {
	return !sp.from.After(t) && (sp.until == nil || sp.until.After(t))
}

// cuts are the rows a late commit cuts, by what is left of each: the part
// before the commit, the part from the next commit on, both or neither.
type cuts struct {
	head, tail, headTail, gone []int
}

// opening is the version of a path a late commit opens, up to end, joined
// to prev, which ends where it starts, and next, which starts at end.
type opening struct {
	end        time.Time
	prev, next *span
}

type lateFile struct {
	fileRow
	opening
}

type lateTree struct {
	treeRow
	opening
}

// spliceLate positions a commit received at received before its set's
// newest and plans its splice through c, reading the store through store.
func (x *Index) spliceLate(ctx context.Context, c *ent.Client, store backup.Getter, commit *proto.Commit, received time.Time, setID int64) (*lateSplice, error) {
	s := &lateSplice{c: c, setID: setID, refs: &treeDiff{store: store, maxPaths: x.maxPaths()}}

	if err := s.position(ctx, received); err != nil {
		return nil, err
	}

	obj, err := store.Get(ctx, commit.Tree)
	if err != nil {
		return nil, fmt.Errorf("root tree %x: %w", commit.Tree.GetHash(), err)
	}

	if obj.GetTree() == nil {
		return nil, fmt.Errorf("%w: root %x is not a tree", proto.ErrInvalidObject, commit.Tree.GetHash())
	}

	root, err := s.refs.flatten(ctx, "", commit.Tree, obj.GetTree())
	if err != nil {
		return nil, err
	}

	return s, s.walk(ctx, commit.Tree, root)
}

// position finds when the commit goes on the timeline: at its receipt, or
// in the next microsecond when another commit of the set was received in
// the same one. It answers errSetMoved for a commit no longer received
// before the set's newest.
func (s *lateSplice) position(ctx context.Context, received time.Time) error {
	grain := received.Truncate(receiptGrain)

	next, err := s.c.CommitRow.Query().Where(commitrow.SetID(s.setID), commitrow.ReceivedAtGTE(grain.Add(receiptGrain))).
		Order(ent.Asc(commitrow.FieldReceivedAt)).First(ctx)
	if ent.IsNotFound(err) {
		return errSetMoved
	}

	if err != nil {
		return err
	}

	taken, err := s.c.CommitRow.Query().Where(commitrow.SetID(s.setID), commitrow.ReceivedAtGTE(grain), commitrow.ReceivedAtLT(grain.Add(receiptGrain))).Exist(ctx)
	if err != nil {
		return err
	}

	s.at, s.next = received, next.ReceivedAt
	if taken {
		s.at, s.tied = grain.Add(receiptGrain), true
		if !next.ReceivedAt.Truncate(receiptGrain).After(s.at) {
			return errNoFreeMicrosecond
		}
	}

	prev, err := s.c.CommitRow.Query().Where(commitrow.SetID(s.setID), commitrow.TombstonedAtIsNil(), commitrow.ReceivedAtLT(s.at)).
		Order(ent.Desc(commitrow.FieldReceivedAt)).First(ctx)
	if err != nil && !ent.IsNotFound(err) {
		return err
	}

	if prev != nil {
		s.livePrev = &prev.ReceivedAt
	}

	after, err := s.c.CommitRow.Query().Where(commitrow.SetID(s.setID), commitrow.TombstonedAtIsNil(), commitrow.ReceivedAtGT(s.at)).
		Order(ent.Asc(commitrow.FieldReceivedAt)).First(ctx)
	if err != nil && !ent.IsNotFound(err) {
		return err
	}

	if after != nil {
		s.liveNext = &after.ReceivedAt
	}

	return nil
}

// live reports whether a row valid at the commit holds a live commit too,
// so what a live commit reaches through it is readable already.
func (s *lateSplice) live(sp span) bool {
	return (s.livePrev != nil && !sp.from.After(*s.livePrev)) || (s.liveNext != nil && (sp.until == nil || sp.until.After(*s.liveNext)))
}

func (s *lateSplice) cut(c *cuts, sp span) {
	head, tail := sp.from.Before(s.at), sp.until == nil || sp.until.After(s.next)

	switch {
	case head && tail:
		c.headTail = append(c.headTail, sp.id)
	case head:
		c.head = append(c.head, sp.id)
	case tail:
		c.tail = append(c.tail, sp.id)
	default:
		c.gone = append(c.gone, sp.id)
	}
}

// open plans the version of a path among the path's rows other than the
// one at index skip, given which of them hold the commit's content.
func (s *lateSplice) open(rows []span, same []bool, skip int) opening {
	o := opening{end: s.next}

	for i, sp := range rows {
		if i != skip && sp.from.After(s.at) && sp.from.Before(o.end) {
			o.end = sp.from
		}
	}

	for i, sp := range rows {
		switch {
		case i == skip || !same[i]:
		case sp.until != nil && sp.until.Equal(s.at):
			o.prev = &rows[i]
		case sp.from.Equal(o.end):
			o.next = &rows[i]
		}
	}

	return o
}

// valid is the index of the row valid at the commit, -1 for none.
func (s *lateSplice) valid(rows []span) int {
	return slices.IndexFunc(rows, func(sp span) bool { return sp.holds(s.at) })
}

func treeSpans(rows []*ent.Tree) []span {
	spans := make([]span, len(rows))
	for i, row := range rows {
		spans[i] = span{id: row.ID, from: row.ValidFrom, until: row.ValidUntil}
	}

	return spans
}

func fileSpans(rows []*ent.File) []span {
	spans := make([]span, len(rows))
	for i, row := range rows {
		spans[i] = span{id: row.ID, from: row.ValidFrom, until: row.ValidUntil}
	}

	return spans
}

// rows reads the rows of the directories that overlap the commit's range
// or border it, by directory and path.
func (s *lateSplice) rows(ctx context.Context, dirs []string) (map[string]map[string][]*ent.Tree, map[string]map[string][]*ent.File, error) {
	trees := make(map[string]map[string][]*ent.Tree, len(dirs))
	files := make(map[string]map[string][]*ent.File, len(dirs))

	err := inBatches(dirs, func(batch []string) error {
		rows, err := s.c.Tree.Query().Where(tree.SetID(s.setID), tree.DirIn(batch...), tree.ValidFromLTE(s.next),
			tree.Or(tree.ValidUntilIsNil(), tree.ValidUntilGTE(s.at))).All(ctx)
		if err != nil {
			return err
		}

		for _, row := range rows {
			if trees[row.Dir] == nil {
				trees[row.Dir] = make(map[string][]*ent.Tree)
			}

			trees[row.Dir][row.Path] = append(trees[row.Dir][row.Path], row)
		}

		found, err := s.c.File.Query().Where(file.SetID(s.setID), file.DirIn(batch...), file.ValidFromLTE(s.next),
			file.Or(file.ValidUntilIsNil(), file.ValidUntilGTE(s.at))).All(ctx)
		for _, row := range found {
			if files[row.Dir] == nil {
				files[row.Dir] = make(map[string][]*ent.File)
			}

			files[row.Dir][row.Path] = append(files[row.Dir][row.Path], row)
		}

		return err
	})

	return trees, files, err
}

// walk plans the commit's flattened root tree a level of directories at a
// time.
func (s *lateSplice) walk(ctx context.Context, rootRef *proto.Ref, root *proto.Tree) error {
	next := []*level{{dir: "", tree: root, ref: rootRef.GetHash()}}

	for len(next) > 0 {
		current := next
		next = nil

		dirs := make([]string, len(current))
		for i, l := range current {
			dirs[i] = l.dir
		}

		trees, files, err := s.rows(ctx, dirs)
		if err != nil {
			return err
		}

		var descend, large []descent
		var vanished []string

		for _, l := range current {
			down, big, gone := s.dir(l, trees[l.dir], files[l.dir])
			descend = append(descend, down...)
			large = append(large, big...)
			vanished = append(vanished, gone...)

			if s.refs.paths += int64(len(l.tree.GetNodes())); s.refs.paths > s.refs.maxPaths {
				return fmt.Errorf("%w: more than %d", errTooManyPaths, s.refs.maxPaths)
			}
		}

		if err := s.refs.refLarge(ctx, large); err != nil {
			return err
		}

		if err := s.cutSubtrees(ctx, vanished); err != nil {
			return err
		}

		refs := make([]*proto.Ref, len(descend))
		for i, sub := range descend {
			refs[i] = sub.node.GetRef()
		}

		subtrees, errs := backup.ReadObjects(ctx, s.refs.store, refs)

		for i, sub := range descend {
			if errs[i] != nil {
				return fmt.Errorf("directory %q: %w", sub.path, errs[i])
			}

			ref := sub.node.GetRef().GetHash()
			if subtrees[i].GetTree() == nil {
				return fmt.Errorf("%w: %x is not a tree", proto.ErrInvalidObject, ref)
			}

			if sub.from.holds(ref) {
				return fmt.Errorf("%w: directory %q holds its own tree %x", proto.ErrInvalidObject, sub.path, ref)
			}

			flat, err := s.refs.flatten(ctx, sub.path, sub.node.GetRef(), subtrees[i].GetTree())
			if err != nil {
				return err
			}

			next = append(next, &level{dir: sub.path, tree: flat, ref: ref, parent: sub.from})
		}
	}

	return nil
}

// dir plans one directory against the rows of its paths and returns the
// directories to descend into, the large files to read and the
// directories the commit does not hold.
func (s *lateSplice) dir(l *level, trees map[string][]*ent.Tree, files map[string][]*ent.File) (descend, large []descent, vanished []string) {
	seen := make(map[string]bool, len(l.tree.GetNodes()))

	for _, node := range l.tree.GetNodes() {
		info := node.GetStat()
		child := proto.JoinPath(l.dir, info.GetName())

		if info.GetLost() && info.IsDir() {
			continue
		}

		seen[child] = true

		for _, ref := range info.MetadataRefs() {
			s.refs.ref(ref.GetHash())
		}

		for _, stream := range slices.Concat(info.GetStreams(), info.GetXattrs()) {
			if stream.GetSize() >= backup.SplitFileSize {
				large = append(large, descent{path: child, node: &proto.TreeNode{Ref: stream.GetRef()}})
			}
		}

		treeRows, fileRows := trees[child], files[child]
		ts, fs := treeSpans(treeRows), fileSpans(fileRows)
		rt, rf := s.valid(ts), s.valid(fs)

		if info.IsDir() {
			if rf >= 0 {
				s.cut(&s.cutFiles, fs[rf])
			}

			ref := node.GetRef().GetHash()

			switch {
			case rt >= 0 && bytes.Equal(treeRows[rt].Ref, ref) && s.live(ts[rt]):
				continue
			case rt >= 0 && bytes.Equal(treeRows[rt].Ref, ref):
			default:
				if rt >= 0 {
					s.cut(&s.cutTrees, ts[rt])
				}

				same := make([]bool, len(treeRows))
				for i, row := range treeRows {
					same[i] = bytes.Equal(row.Ref, ref)
				}

				s.trees = append(s.trees, lateTree{treeRow{path: child, dir: l.dir, ref: ref}, s.open(ts, same, rt)})
			}

			descend = append(descend, descent{path: child, node: node, from: l})

			continue
		}

		if rt >= 0 {
			s.cut(&s.cutTrees, ts[rt])
			vanished = append(vanished, child)
		}

		switch {
		case rf >= 0 && sameFile(fileRows[rf], node) && s.live(fs[rf]):
			continue
		case rf >= 0 && sameFile(fileRows[rf], node):
		default:
			if rf >= 0 {
				s.cut(&s.cutFiles, fs[rf])
			}

			same := make([]bool, len(fileRows))
			for i, row := range fileRows {
				same[i] = sameFile(row, node)
			}

			s.files = append(s.files, lateFile{fileRow{path: child, dir: l.dir, node: node}, s.open(fs, same, rf)})
		}

		if info.GetType() == proto.NodeType_NODE_SYMLINK || info.GetLost() {
			continue
		}

		s.refs.ref(node.GetRef().GetHash())

		if info.GetSize() >= backup.SplitFileSize {
			large = append(large, descent{path: child, node: node})
		}
	}

	for p, rows := range trees {
		if r := s.valid(treeSpans(rows)); r >= 0 && !seen[p] {
			s.cut(&s.cutTrees, treeSpans(rows)[r])
			vanished = append(vanished, p)
		}
	}

	for p, rows := range files {
		if r := s.valid(fileSpans(rows)); r >= 0 && !seen[p] {
			s.cut(&s.cutFiles, fileSpans(rows)[r])
		}
	}

	return descend, large, vanished
}

// cutSubtrees plans cutting every row valid at the commit below the
// directories.
func (s *lateSplice) cutSubtrees(ctx context.Context, dirs []string) error {
	for len(dirs) > 0 {
		var below []string

		err := inBatches(dirs, func(batch []string) error {
			trees, err := s.c.Tree.Query().Where(tree.SetID(s.setID), tree.DirIn(batch...), tree.ValidFromLTE(s.at),
				tree.Or(tree.ValidUntilIsNil(), tree.ValidUntilGT(s.at))).All(ctx)
			if err != nil {
				return err
			}

			for _, row := range trees {
				s.cut(&s.cutTrees, span{id: row.ID, from: row.ValidFrom, until: row.ValidUntil})
				below = append(below, row.Path)
			}

			files, err := s.c.File.Query().Where(file.SetID(s.setID), file.DirIn(batch...), file.ValidFromLTE(s.at),
				file.Or(file.ValidUntilIsNil(), file.ValidUntilGT(s.at))).All(ctx)
			for _, row := range files {
				s.cut(&s.cutFiles, span{id: row.ID, from: row.ValidFrom, until: row.ValidUntil})
			}

			return err
		})
		if err != nil {
			return err
		}

		dirs = below
	}

	return nil
}

// apply makes the planned writes. The cuts go first: a row starting at
// the commit has to move to the next commit before a version opens there.
func (s *lateSplice) apply(ctx context.Context, x *Index) error {
	if err := s.applyCuts(ctx, x, file.Table, file.Columns, s.cutFiles); err != nil {
		return err
	}

	if err := s.applyCuts(ctx, x, tree.Table, tree.Columns, s.cutTrees); err != nil {
		return err
	}

	var trees []*ent.TreeCreate
	var files []*ent.FileCreate

	for _, v := range s.trees {
		done, err := s.join(ctx, x, tree.Table, v.opening)
		if err != nil {
			return err
		}

		if !done {
			trees = append(trees, s.c.Tree.Create().SetSetID(s.setID).SetPath(v.path).SetDir(v.dir).SetValidFrom(s.at).SetValidUntil(v.end).SetRef(v.ref))
		}
	}

	for _, v := range s.files {
		done, err := s.join(ctx, x, file.Table, v.opening)
		if err != nil {
			return err
		}

		if !done {
			files = append(files, newFileRow(s.c, s.setID, v.fileRow, s.at).SetValidUntil(v.end))
		}
	}

	err := inBatches(trees, func(batch []*ent.TreeCreate) error { return s.c.Tree.CreateBulk(batch...).Exec(ctx) })
	if err != nil {
		return err
	}

	return inBatches(files, func(batch []*ent.FileCreate) error { return s.c.File.CreateBulk(batch...).Exec(ctx) })
}

// applyCuts cuts the rows of a files or trees table. A row with a head
// and a tail is copied for the tail before the original ends at the
// commit.
func (s *lateSplice) applyCuts(ctx context.Context, x *Index, table string, columns []string, c cuts) error {
	var kept []string
	for _, col := range columns {
		if col != file.FieldID && col != file.FieldValidFrom {
			kept = append(kept, `"`+col+`"`)
		}
	}

	list := strings.Join(kept, ", ")

	err := inBatches(c.headTail, func(ids []int) error {
		query := fmt.Sprintf("INSERT INTO %s (%s, valid_from) SELECT %s, ? FROM %s WHERE id IN (%s)",
			table, list, list, table, strings.TrimSuffix(strings.Repeat("?, ", len(ids)), ", "))

		args := append([]any{s.next}, anys(ids)...)
		_, err := s.c.ExecContext(ctx, x.rebind(query), args...)

		return err
	})
	if err != nil {
		return err
	}

	statements := []struct {
		ids   []int
		query string
		value any
	}{
		{slices.Concat(c.head, c.headTail), "UPDATE %s SET valid_until = ? WHERE id IN (%s)", s.at},
		{c.tail, "UPDATE %s SET valid_from = ? WHERE id IN (%s)", s.next},
		{c.gone, "DELETE FROM %s WHERE id IN (%s)", nil},
	}

	for _, st := range statements {
		err := inBatches(st.ids, func(ids []int) error {
			query := fmt.Sprintf(st.query, table, strings.TrimSuffix(strings.Repeat("?, ", len(ids)), ", "))

			args := anys(ids)
			if st.value != nil {
				args = append([]any{st.value}, args...)
			}

			_, err := s.c.ExecContext(ctx, x.rebind(query), args...)

			return err
		})
		if err != nil {
			return err
		}
	}

	return nil
}

// join opens a version by stretching the rows it joins, and reports
// whether it did; a version that joins none is created.
func (s *lateSplice) join(ctx context.Context, x *Index, table string, o opening) (bool, error) {
	exec := func(query string, args ...any) error {
		_, err := s.c.ExecContext(ctx, x.rebind(fmt.Sprintf(query, table)), args...)
		return err
	}

	switch {
	case o.prev != nil && o.next != nil:
		if err := exec("DELETE FROM %s WHERE id = ?", o.next.id); err != nil {
			return false, err
		}

		return true, exec("UPDATE %s SET valid_until = ? WHERE id = ?", o.next.until, o.prev.id)
	case o.prev != nil:
		return true, exec("UPDATE %s SET valid_until = ? WHERE id = ?", o.end, o.prev.id)
	case o.next != nil:
		return true, exec("UPDATE %s SET valid_from = ? WHERE id = ?", s.at, o.next.id)
	default:
		return false, nil
	}
}

// applyLate writes a planned late commit under its set's lock, walking it
// again over the trees its plan read, and reports whether it indexed it.
// A tree the plan did not read means the set moved on.
func (x *Index) applyLate(ctx context.Context, commit *proto.Commit, ref *proto.Ref, setID int64, evaluate bool, plan *commitPlan, steps *laps.Laps) (bool, error) {
	indexed := false

	err := x.tx(ctx, func(tx *ent.Tx) error {
		c := tx.Client()

		if _, err := x.lockSet(ctx, tx, setID); err != nil {
			return err
		}

		skip, err := x.skipCommit(ctx, c, commit, ref, setID, false)
		if err != nil || skip {
			return err
		}

		s, err := x.spliceLate(ctx, c, plan.late.read, commit, plan.late.received, setID)
		if errors.Is(err, errNoFreeMicrosecond) {
			x.logger().Warn("not indexing commit received in the same microsecond as two others of its set", "ref", fmt.Sprintf("%x", ref.Hash))
			return nil
		}

		if err != nil {
			return err
		}

		for _, hash := range s.refs.refs {
			if !plan.late.held[string(hash)] {
				return errSetMoved
			}
		}

		steps.Lap("recheck")

		if err := s.apply(ctx, x); err != nil {
			return err
		}

		steps.Lap("writes")

		size, files, err := logicalSize(ctx, c, setID, s.at)
		if err != nil {
			return err
		}

		if err := newCommitRow(c, commit, ref, setID, s.at).SetLogicalSize(size).SetFileCount(files).SetIncomplete(commit.GetIncomplete()).Exec(ctx); err != nil {
			return err
		}

		if err := setRef(ctx, c, setID, ref.Hash); err != nil {
			return err
		}

		if err := addSetRefs(ctx, c, setID, s.refs.refs); err != nil {
			return err
		}

		steps.Lap("row")

		if evaluate {
			if err := x.evaluateSet(ctx, tx, setID, x.now()); err != nil {
				return err
			}

			steps.Lap("retention")
		}

		plan.placement, plan.at = late, s.at
		if s.tied {
			plan.placement = lateTied
		}

		indexed = true

		return nil
	})

	steps.Lap("commit")

	return indexed, err
}
