package sql

import (
	"fmt"
	"testing"
	"time"

	"github.com/gobackio/goback/backup/schedule"
	"github.com/gobackio/goback/index/sql/ent"
	"github.com/gobackio/goback/index/sql/ent/commitrow"
	"github.com/gobackio/goback/proto"

	"github.com/stretchr/testify/require"
)

var (
	daily = schedule.Expectation{Set: "world", Kind: schedule.Every, LongestGap: 24 * time.Hour, Jitter: 30 * time.Minute}
	wal   = schedule.Expectation{Set: "db/wal", Kind: schedule.Receiver, CommitEvery: time.Minute}
)

func (f *fixture) report(agent string, sets ...schedule.Expectation) {
	f.t.Helper()
	require.NoError(f.t, f.x.ReportSchedule(f.ctx, schedule.Report{Agent: agent, Sets: sets}))
}

func (f *fixture) reported(name string) *schedule.Reported {
	f.t.Helper()

	set, err := f.x.GetSet(f.ctx, name)
	require.NoError(f.t, err)

	return set.Schedule
}

func TestAReportRecordsWhatTheAgentExpectsOfEachSet(t *testing.T) {
	f := newFixture(t)
	f.commit("world", f.tree(f.file("a.txt", "one")), false)
	at := f.clock

	f.report("node-1", daily, wal)

	require.Equal(t, &schedule.Reported{Expectation: daily, Agent: "node-1", Since: at, At: at}, f.reported("world"))

	f.commit("db/wal", f.tree(f.file("0001", "wal")), false)
	require.Equal(t, &schedule.Reported{Expectation: wal, Agent: "node-1", Since: at, At: at}, f.reported("db/wal"), "a set reported before its first commit")
}

func TestAReportAgainKeepsSinceWhenItsAgentFirstReportedTheSet(t *testing.T) {
	f := newFixture(t)
	f.commit("world", f.tree(f.file("a.txt", "one")), false)
	first := f.clock

	f.report("node-1", daily)
	f.advance(time.Hour)

	hourly := daily
	hourly.LongestGap = time.Hour
	f.report("node-1", hourly)

	require.Equal(t, &schedule.Reported{Expectation: hourly, Agent: "node-1", Since: first, At: f.clock}, f.reported("world"))

	f.advance(time.Hour)
	f.report("node-2", hourly)
	require.Equal(t, &schedule.Reported{Expectation: hourly, Agent: "node-2", Since: f.clock, At: f.clock}, f.reported("world"), "another agent reports the set from now")
}

func TestAReportDropsTheSetsItsAgentNoLongerLists(t *testing.T) {
	f := newFixture(t)
	for _, set := range []string{"world", "logs", "other"} {
		f.commit(set, f.tree(f.file("a.txt", set)), false)
	}

	logs := daily
	logs.Set = "logs"
	other := daily
	other.Set = "other"

	f.report("node-1", daily, logs)
	f.report("node-2", other)
	f.report("node-1", daily)

	require.NotNil(t, f.reported("world"))
	require.Nil(t, f.reported("logs"))
	require.NotNil(t, f.reported("other"), "another agent's sets stay")

	f.report("node-1")
	require.Nil(t, f.reported("world"))
}

func TestASetNoAgentReportedForThirtyDaysExpectsNothing(t *testing.T) {
	f := newFixture(t)
	f.commit("world", f.tree(f.file("a.txt", "one")), false)
	f.commit("other", f.tree(f.file("a.txt", "two")), false)

	other := daily
	other.Set = "other"

	f.report("node-2", other)
	f.advance(schedule.StaleAfter + time.Second)
	require.Nil(t, f.reported("other"))

	f.report("node-1", daily)
	n, err := f.x.client.Schedule.Query().Count(f.ctx)
	require.NoError(t, err)
	require.Equal(t, 1, n, "a report drops what went stale")
}

func TestASetIsLateByItsReportedScheduleAndNewestCommit(t *testing.T) {
	f := newFixture(t)
	f.commit("world", f.tree(f.file("a.txt", "one")), false)
	newest := f.clock

	f.report("node-1", daily)

	sets, err := f.x.ListSets(f.ctx)
	require.NoError(t, err)
	require.Len(t, sets, 1)
	require.Equal(t, newest, sets[0].NewestAt)
	require.False(t, sets[0].Late(f.clock))
	require.True(t, sets[0].Late(f.clock.Add(37*time.Hour)))

	require.NoError(t, f.x.DeleteSet(f.ctx, "world", false))
	set, err := f.x.GetSet(f.ctx, "world")
	require.NoError(t, err)
	require.False(t, set.Late(f.clock.Add(37*time.Hour)), "a closed set is never late")
}

func TestASetsNewestCommitIsItsNewestLiveOne(t *testing.T) {
	f := newFixture(t)
	received := map[string][]time.Time{}
	refs := map[string][]*proto.Ref{}
	for _, set := range []string{"live", "retired", "tombstoned", "deleted", "gone"} {
		for i := range 3 {
			refs[set] = append(refs[set], f.commit(set, f.tree(f.file("a.txt", fmt.Sprint(set, i))), false))
			received[set] = append(received[set], f.commitRow(refs[set][i]).ReceivedAt.UTC())
			f.advance(time.Minute)
		}
	}

	update := func(set string, from int) *ent.CommitRowUpdate {
		hashes := make([][]byte, 0, 3)
		for _, ref := range refs[set][from:] {
			hashes = append(hashes, ref.Hash)
		}

		return f.x.client.CommitRow.Update().Where(commitrow.RefIn(hashes...))
	}
	require.NoError(t, update("retired", 1).SetRetireAt(f.clock).Exec(f.ctx))
	require.NoError(t, update("tombstoned", 2).SetTombstonedAt(f.clock).Exec(f.ctx))
	require.NoError(t, update("deleted", 1).SetDeletedAt(f.clock).Exec(f.ctx))
	require.NoError(t, update("gone", 0).SetRetireAt(f.clock).Exec(f.ctx))

	sets, err := f.x.ListSets(f.ctx)
	require.NoError(t, err)

	newest := map[string]time.Time{}
	for _, s := range sets {
		newest[s.Name] = s.NewestAt
	}
	require.Equal(t, map[string]time.Time{
		"live":       received["live"][2],
		"retired":    received["retired"][0],
		"tombstoned": received["tombstoned"][1],
		"deleted":    received["deleted"][0],
		"gone":       {},
	}, newest)
}
