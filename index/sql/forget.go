package sql

import (
	"context"
	"time"

	"github.com/gobackio/goback/backup"
	"github.com/gobackio/goback/index/sql/ent"
	"github.com/gobackio/goback/index/sql/ent/commitrow"
	"github.com/gobackio/goback/index/sql/ent/predicate"
	"github.com/gobackio/goback/proto"
)

// ForgetCollected deletes the rows of commits tombstoned before before that
// the store no longer holds, and returns how many went. The index refuses
// a forgotten commit as it refuses any tombstoned one, and reports it
// nowhere else. Rows a set still reads stay, and nothing is forgotten when
// the store cannot tell which commits it holds.
func (x *Index) ForgetCollected(ctx context.Context, before time.Time) (int, error) {
	reviver, ok := storeAs[backup.Reviver](x.ObjectStore)
	if !ok {
		return 0, nil
	}

	ctx, span := tracer.Start(ctx, "Index.ForgetCollected")
	defer span.End()

	ids, err := x.client.Set.Query().IDs(ctx)
	if err != nil {
		return 0, err
	}

	forgotten := 0

	for _, id := range ids {
		n, err := x.forgetCollected(ctx, reviver, id, before.UTC())
		forgotten += n

		if err != nil {
			return forgotten, err
		}
	}

	return forgotten, nil
}

func (x *Index) forgetCollected(ctx context.Context, reviver backup.Reviver, setID int64, before time.Time) (int, error) {
	forgotten := 0
	var last *ent.CommitRow

	for {
		query := x.client.CommitRow.Query().Where(commitrow.SetID(setID), commitrow.TombstonedAtLT(before), commitrow.PresenceIsNil())
		if last != nil {
			query.Where(commitrow.Or(
				commitrow.TombstonedAtGT(*last.TombstonedAt),
				commitrow.And(commitrow.TombstonedAt(*last.TombstonedAt), commitrow.IDGT(last.ID)),
			))
		}

		rows, err := query.Order(ent.Asc(commitrow.FieldTombstonedAt), ent.Asc(commitrow.FieldID)).Limit(objectBatch).
			Select(commitrow.FieldRef, commitrow.FieldTombstonedAt).All(ctx)
		if err != nil || len(rows) == 0 {
			return forgotten, err
		}

		refs := make([]*proto.Ref, len(rows))
		for i, row := range rows {
			refs[i] = &proto.Ref{Hash: row.Ref}
		}

		holds, err := reviver.Holds(ctx, refs)
		if err != nil {
			return forgotten, err
		}

		var gone [][]byte

		for i, held := range holds {
			if !held {
				gone = append(gone, refs[i].Hash)
			}
		}

		n, err := x.forgetRows(ctx, setID, before, gone)
		forgotten += n

		if err != nil || len(rows) < objectBatch {
			return forgotten, err
		}

		last = rows[len(rows)-1]
	}
}

// forgetRows deletes the rows of the set's commits among refs that nothing
// reads any more, under the set's lock, after making sure deleted_refs
// keeps refusing each.
func (x *Index) forgetRows(ctx context.Context, setID int64, before time.Time, refs [][]byte) (int, error) {
	if len(refs) == 0 {
		return 0, nil
	}

	forgotten := 0

	err := x.tx(ctx, func(tx *ent.Tx) error {
		s, err := x.lockSet(ctx, tx, setID)
		if err != nil {
			return err
		}

		cutoff := before
		if s.PrunePendingSince != nil && s.PrunePendingSince.Before(cutoff) {
			cutoff = *s.PrunePendingSince
		}

		where := []predicate.CommitRow{commitrow.SetID(setID), commitrow.RefIn(refs...), commitrow.TombstonedAtLT(cutoff), commitrow.PresenceIsNil()}

		newest, err := tx.CommitRow.Query().Where(commitrow.SetID(setID)).Order(ent.Desc(commitrow.FieldReceivedAt)).Limit(1).IDs(ctx)
		if err != nil {
			return err
		}

		if len(newest) > 0 {
			where = append(where, commitrow.IDNEQ(newest[0]))
		}

		rows, err := tx.CommitRow.Query().Where(where...).Select(commitrow.FieldRef, commitrow.FieldTombstonedAt).All(ctx)
		if err != nil || len(rows) == 0 {
			return err
		}

		forgotten = len(rows)

		return forgetTombstoned(ctx, tx.Client(), rows)
	})

	return forgotten, err
}

// forgetTombstoned deletes the rows of tombstoned commits, read with their
// ref and tombstone time, after making sure deleted_refs keeps refusing
// each.
func forgetTombstoned(ctx context.Context, c *ent.Client, rows []*ent.CommitRow) error {
	return inBatches(rows, func(batch []*ent.CommitRow) error {
		deleted := make([]*ent.DeletedRefCreate, len(batch))
		ids := make([]int, len(batch))

		for i, row := range batch {
			deleted[i] = c.DeletedRef.Create().SetRef(row.Ref).SetTombstonedAt(*row.TombstonedAt)
			ids[i] = row.ID
		}

		if err := ignoreNoRows(c.DeletedRef.CreateBulk(deleted...).OnConflict().DoNothing().Exec(ctx)); err != nil {
			return err
		}

		_, err := c.CommitRow.Delete().Where(commitrow.IDIn(ids...)).Exec(ctx)

		return err
	})
}
