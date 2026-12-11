package sql

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestCompactGivesFreePagesBackPastAQuarter(t *testing.T) {
	ctx := context.Background()
	x := New(t.TempDir(), newMemStore())
	require.NoError(t, x.Open())
	t.Cleanup(func() { _ = x.Close() })

	pragma := func(name string) int64 {
		var n int64
		require.NoError(t, x.db.QueryRowContext(ctx, "PRAGMA "+name).Scan(&n))
		return n
	}
	exec := func(query string) {
		_, err := x.db.ExecContext(ctx, query)
		require.NoError(t, err)
	}

	require.EqualValues(t, 64<<20, pragma("journal_size_limit"))

	exec("CREATE TABLE filler (b BLOB)")
	exec("WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM n WHERE i < 2000) INSERT INTO filler SELECT randomblob(4096) FROM n")

	exec("DELETE FROM filler WHERE rowid <= 100")
	free := pragma("freelist_count")
	require.Positive(t, free)
	require.NoError(t, x.Compact(ctx))
	require.Equal(t, free, pragma("freelist_count"))

	pages := pragma("page_count")
	exec("DROP TABLE filler")
	require.NoError(t, x.Compact(ctx))
	require.Zero(t, pragma("freelist_count"))
	require.Less(t, pragma("page_count"), pages/10)
}
