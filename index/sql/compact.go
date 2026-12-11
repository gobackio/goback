package sql

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"

	"entgo.io/ent/dialect"
)

// tempDir guards SQLite's temporary directory, one setting for the whole
// process.
var tempDir sync.Mutex

// Compact gives a SQLite index's free pages back to the disk once at least
// a quarter of its pages are free, rewriting the database with its
// temporary copy in the index's directory; writers wait until it is done.
// It does nothing on Postgres.
func (x *Index) Compact(ctx context.Context) error {
	if x.db == nil {
		return errors.New("the index is not open")
	}

	if x.dialect != dialect.SQLite {
		return nil
	}

	conn, err := x.db.Conn(ctx)
	if err != nil {
		return err
	}
	defer conn.Close()

	var free, pages int64
	if err := conn.QueryRowContext(ctx, "PRAGMA freelist_count").Scan(&free); err != nil {
		return err
	}

	if err := conn.QueryRowContext(ctx, "PRAGMA page_count").Scan(&pages); err != nil {
		return err
	}

	if pages == 0 || free*4 < pages {
		return nil
	}

	if x.dir != "" {
		tempDir.Lock()
		defer tempDir.Unlock()

		if _, err := conn.ExecContext(ctx, "PRAGMA temp_store_directory = "+quote(x.dir)); err != nil {
			return fmt.Errorf("placing the index's temporary files: %w", err)
		}
		defer conn.ExecContext(context.WithoutCancel(ctx), "PRAGMA temp_store_directory = ''")
	}

	if _, err := conn.ExecContext(ctx, "VACUUM"); err != nil {
		return fmt.Errorf("compacting the index: %w", err)
	}

	if _, err := conn.ExecContext(ctx, "PRAGMA wal_checkpoint(TRUNCATE)"); err != nil {
		return fmt.Errorf("truncating the index's log: %w", err)
	}

	return nil
}

func quote(s string) string {
	return "'" + strings.ReplaceAll(s, "'", "''") + "'"
}
