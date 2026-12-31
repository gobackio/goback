package sql

import (
	"strings"
	"testing"
	"time"

	"github.com/gobackio/goback/index/sql/ent/commitrow"

	"entgo.io/ent/dialect"
	entsql "entgo.io/ent/dialect/sql"
	"github.com/stretchr/testify/require"
)

// plan is how SQLite answers query on x's database.
func plan(t *testing.T, x *Index, query string, args ...any) string {
	t.Helper()

	rows, err := x.db.Query("EXPLAIN QUERY PLAN "+query, args...)
	require.NoError(t, err)
	defer rows.Close()

	var steps []string
	for rows.Next() {
		var id, parent, unused int
		var detail string
		require.NoError(t, rows.Scan(&id, &parent, &unused, &detail))
		steps = append(steps, detail)
	}
	require.NoError(t, rows.Err())

	return strings.Join(steps, "\n")
}

func TestADirectoryAtAnyTimeIsListedThroughAnIndex(t *testing.T) {
	x := openMemory(t, newMemStore())
	at := time.Date(2026, 9, 16, 8, 0, 0, 0, time.UTC)

	for table, index := range map[string]string{"files": "files_dir_validity", "trees": "trees_dir_validity"} {
		query := "SELECT * FROM " + table + " WHERE set_id = ? AND dir = ? AND valid_from <= ? AND (valid_until IS NULL OR valid_until > ?)"
		require.Contains(t, plan(t, x, query, 1, "d", at, at), "USING INDEX "+index, table)

		open := "SELECT * FROM " + table + " WHERE set_id = ? AND dir IN (?, ?) AND valid_until IS NULL"
		require.Regexp(t, `USING INDEX \w+_(open|dir_validity \(set_id=\? AND dir=\? AND valid_until=\?\))`, plan(t, x, open, 1, "d", "e"),
			"%s: the open rows of a directory are found without its closed ones", table)
	}
}

func TestADirectorysOpenEntriesArePagedInPathOrderFromAnIndex(t *testing.T) {
	x := openMemory(t, newMemStore())

	for table, index := range map[string]string{"files": "files_open", "trees": "trees_open"} {
		query := "SELECT * FROM " + table + " WHERE set_id = ? AND dir = ? AND valid_until IS NULL AND path > ? ORDER BY path LIMIT ?"
		steps := plan(t, x, query, 1, "d", "d/a", 100)
		require.Contains(t, steps, "USING INDEX "+index+" (set_id=? AND dir=? AND path>?)", table)
		require.NotContains(t, steps, "TEMP B-TREE", table)
	}
}

func TestTheVersionsOfFileObjectsAreFoundThroughAnIndex(t *testing.T) {
	x := openMemory(t, newMemStore())

	require.Contains(t, plan(t, x, "SELECT * FROM files WHERE ref IN (?, ?)", []byte("a"), []byte("b")), "USING INDEX files_ref_lost")
}

func TestADamageCheckPagesFileRefsFromAnIndexAlone(t *testing.T) {
	x := openMemory(t, newMemStore())

	query := "SELECT DISTINCT ref FROM files WHERE ref IS NOT NULL AND NOT lost AND ref > ? ORDER BY ref LIMIT 10"
	require.Contains(t, plan(t, x, query, []byte("a")), "USING COVERING INDEX files_ref_lost")
}

func TestASetsLostVersionsAreFoundThroughAnIndex(t *testing.T) {
	x := openMemory(t, newMemStore())

	require.Contains(t, plan(t, x, "SELECT * FROM files WHERE set_id = ? AND lost ORDER BY path, valid_from", 1), "USING INDEX files_lost")
}

func TestCommitsByTombstoneAreFoundThroughAnIndex(t *testing.T) {
	x := openMemory(t, newMemStore())
	at := time.Date(2026, 9, 16, 8, 0, 0, 0, time.UTC)

	require.Contains(t, plan(t, x, "SELECT * FROM commits WHERE set_id = ? AND tombstoned_at IS NULL AND retire_at IS NULL AND deleted_at IS NULL AND received_at >= ?", 1, at),
		"USING INDEX commits_untombstoned")
	require.Contains(t, plan(t, x, "SELECT * FROM commits WHERE set_id = ? AND tombstoned_at >= ?", 1, at), "USING INDEX commits_tombstoned")
}

func TestTheRowsOfAGapAreFoundThroughAnIndex(t *testing.T) {
	x := openMemory(t, newMemStore())
	after, before := time.Date(2026, 9, 16, 8, 0, 0, 0, time.UTC), time.Date(2026, 9, 17, 8, 0, 0, 0, time.UTC)

	for table, index := range map[string]string{"files": "files_by_valid_until", "trees": "trees_by_valid_until"} {
		query := "SELECT * FROM " + table + " WHERE set_id = ? AND valid_from > ? AND valid_until > ? AND valid_until <= ?"
		require.Contains(t, plan(t, x, query, 1, after, after, before), "USING INDEX "+index, table)
	}
}

func TestASetsNewestLiveCommitIsReadFromTheEndOfAnIndex(t *testing.T) {
	x := openMemory(t, newMemStore())

	s := entsql.Dialect(dialect.SQLite).Select(commitrow.FieldSetID, commitrow.FieldReceivedAt).From(entsql.Table(commitrow.Table))
	newestLiveCommitOf([]int64{1, 2})(s)
	query, args := s.Query()

	steps := plan(t, x, query, args...)
	require.Contains(t, steps, "USING INDEX commits_untombstoned (set_id=?)")
	require.NotContains(t, steps, "TEMP B-TREE")
	require.NotContains(t, steps, "SCAN")
}
