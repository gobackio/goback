package sql

import (
	"context"
	"errors"
	"time"

	"github.com/gobackio/goback/backup"
	"github.com/gobackio/goback/index"
	"github.com/gobackio/goback/index/sql/ent"
	"github.com/gobackio/goback/index/sql/ent/commitrow"
	"github.com/gobackio/goback/index/sql/ent/file"
	"github.com/gobackio/goback/index/sql/ent/predicate"
	"github.com/gobackio/goback/index/sql/ent/tree"
	"github.com/gobackio/goback/index/sql/mapping"
	"github.com/gobackio/goback/proto"
)

// CommitDetailsBefore pages through a set's live, complete commits by
// receipt, newest first: those received before before, or all of them
// when it is zero. It returns at most limit, every one when limit is
// zero, and then the others received at the same instant as the last, so
// the last one's ReceivedAtNs is the before of the next page.
func (x *Index) CommitDetailsBefore(ctx context.Context, backupSet string, before time.Time, limit int) ([]index.CommitDetail, error) {
	setID, err := findSet(ctx, x.client, backupSet)
	if errors.Is(err, backup.ErrNotFound) {
		return nil, nil
	}

	if err != nil {
		return nil, err
	}

	live := func() *ent.CommitRowQuery {
		return x.client.CommitRow.Query().Where(commitrow.SetID(setID), commitrow.Partial(false), liveCommit()).WithSet()
	}

	query := live().Order(ent.Desc(commitrow.FieldReceivedAt), ent.Desc(commitrow.FieldID))
	if !before.IsZero() {
		query.Where(commitrow.ReceivedAtLT(before.UTC()))
	}

	if limit > 0 {
		query.Limit(limit)
	}

	rows, err := query.All(ctx)
	if err != nil {
		return nil, err
	}

	if limit > 0 && len(rows) == limit {
		last := rows[len(rows)-1]

		rest, err := live().Where(commitrow.ReceivedAt(last.ReceivedAt), commitrow.IDLT(last.ID)).
			Order(ent.Desc(commitrow.FieldID)).All(ctx)
		if err != nil {
			return nil, err
		}

		rows = append(rows, rest...)
	}

	return mapAll(rows, m.CommitDetail), nil
}

// TrashedCommits implements backup.Retention.
func (x *Index) TrashedCommits(ctx context.Context, backupSet string, before time.Time, limit int) ([]*proto.TrashedCommit, error) {
	setID, err := findSet(ctx, x.client, backupSet)
	if errors.Is(err, backup.ErrNotFound) {
		return nil, nil
	}

	if err != nil {
		return nil, err
	}

	trashed := func() *ent.CommitRowQuery {
		return x.client.CommitRow.Query().
			Where(commitrow.SetID(setID), commitrow.Partial(false), commitrow.DeletedAtNotNil(), commitrow.TombstonedAtIsNil()).
			WithSet()
	}

	query := trashed().Order(ent.Desc(commitrow.FieldDeletedAt), ent.Desc(commitrow.FieldID))
	if !before.IsZero() {
		query.Where(commitrow.DeletedAtLT(before.UTC()))
	}

	if limit > 0 {
		query.Limit(limit)
	}

	rows, err := query.All(ctx)
	if err != nil {
		return nil, err
	}

	if limit > 0 && len(rows) == limit {
		last := rows[len(rows)-1]

		rest, err := trashed().Where(commitrow.DeletedAt(*last.DeletedAt), commitrow.IDLT(last.ID)).
			Order(ent.Desc(commitrow.FieldID)).All(ctx)
		if err != nil {
			return nil, err
		}

		rows = append(rows, rest...)
	}

	return mapAll(rows, m.TrashedCommit), nil
}

// VersionsBefore pages through the versions of a path that a live commit
// of the set contains, newest first: those first held before before, or
// all of them when it is zero, at most limit, every one when limit is
// zero. The last one's From is the before of the next page.
func (x *Index) VersionsBefore(ctx context.Context, backupSet string, name string, before time.Time, limit int) ([]index.Version, error) {
	setID, err := findSet(ctx, x.client, backupSet)
	if errors.Is(err, backup.ErrNotFound) {
		return nil, nil
	}

	if err != nil {
		return nil, err
	}

	query := x.client.File.Query().
		Where(file.SetID(setID), file.Path(name), predicate.File(heldByCommit(liveCommitColumns))).
		Order(ent.Desc(file.FieldValidFrom))
	if !before.IsZero() {
		query.Where(file.ValidFromLT(before.UTC()))
	}

	if limit > 0 {
		query.Limit(limit)
	}

	rows, err := query.All(ctx)
	if err != nil {
		return nil, err
	}

	return mapAll(rows, m.Version), nil
}

// ReadDirAfter pages through what ReadDir lists, ordered by path byte by
// byte rather than by name: the entries whose paths sort after after, at
// most limit, every one when limit is zero. An entry's path is
// proto.JoinPath(dir, its name), and the last one's is the after of the
// next page.
func (x *Index) ReadDirAfter(ctx context.Context, backupSet string, dir string, notAfter time.Time, after string, limit int) ([]*proto.TreeNode, error) {
	setID, err := findSet(ctx, x.client, backupSet)
	if errors.Is(err, backup.ErrNotFound) {
		return nil, nil
	}

	if err != nil {
		return nil, err
	}

	at := notAfter.UTC()

	files := func(open bool) ([]listed, error) {
		query := x.client.File.Query().Where(
			file.SetID(setID), file.Dir(dir), file.ValidFromLTE(at), file.PathGT(after),
			predicate.File(heldByCommit(liveCommitColumns)),
		).Order(ent.Asc(file.FieldPath))
		if open {
			query.Where(file.ValidUntilIsNil())
		} else {
			query.Where(file.ValidUntilGT(at))
		}

		if limit > 0 {
			query.Limit(limit)
		}

		rows, err := query.All(ctx)

		return mapAll(rows, func(row *ent.File) listed { return listed{row.Path, m.TreeNode(row)} }), err
	}

	trees := func(open bool) ([]listed, error) {
		query := x.client.Tree.Query().Where(
			tree.SetID(setID), tree.Dir(dir), tree.ValidFromLTE(at), tree.PathGT(after),
			predicate.Tree(heldByCommit(liveCommitColumns)),
		).Order(ent.Asc(tree.FieldPath))
		if open {
			query.Where(tree.ValidUntilIsNil())
		} else {
			query.Where(tree.ValidUntilGT(at))
		}

		if limit > 0 {
			query.Limit(limit)
		}

		rows, err := query.All(ctx)

		return mapAll(rows, func(row *ent.Tree) listed { return listed{row.Path, directory(row)} }), err
	}

	openAndClosed := func(read func(open bool) ([]listed, error)) ([]listed, error) {
		open, err := read(true)
		if err != nil {
			return nil, err
		}

		closed, err := read(false)

		return mergeListed(limit, open, closed), err
	}

	fileEntries, err := openAndClosed(files)
	if err != nil {
		return nil, err
	}

	treeEntries, err := openAndClosed(trees)
	if err != nil {
		return nil, err
	}

	entries := mergeListed(limit, fileEntries, treeEntries)

	return mapAll(entries, func(e listed) *proto.TreeNode { return e.node }), nil
}

// listed is an entry of a directory page with the path it sorts by.
type listed struct {
	path string
	node *proto.TreeNode
}

// mergeListed merges two lists sorted by path into one, at most limit long
// unless limit is zero, taking b's entry first when paths tie.
func mergeListed(limit int, a, b []listed) []listed {
	merged := make([]listed, 0, len(a)+len(b))
	for len(a) > 0 || len(b) > 0 {
		if limit > 0 && len(merged) == limit {
			break
		}

		if len(b) == 0 || (len(a) > 0 && a[0].path < b[0].path) {
			merged = append(merged, a[0])
			a = a[1:]

			continue
		}

		merged = append(merged, b[0])
		b = b[1:]
	}

	return merged
}

// directory is a trees row as ReadDir lists it.
func directory(row *ent.Tree) *proto.TreeNode {
	return &proto.TreeNode{
		Stat: &proto.FileInfo{Name: mapping.Base(row.Path), Type: proto.NodeType_NODE_DIRECTORY},
		Ref:  mapping.Ref(row.Ref),
	}
}
