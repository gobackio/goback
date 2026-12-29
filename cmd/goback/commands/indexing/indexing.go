// Package indexing indexes objects the store already holds.
package indexing

import (
	"log"
	"os"

	"github.com/gobackio/goback/cmd/goback/commands/common"
	"github.com/gobackio/goback/cmd/goback/commands/common/views"
	"github.com/gobackio/goback/index"

	"github.com/urfave/cli"
)

// Command is the index command.
var Command = cli.Command{
	Name:  "index",
	Usage: "Add objects the store already holds to the index without a full rebuild",
	Subcommands: []cli.Command{
		{
			Name:        "commits",
			Usage:       "Index the commits listed in a file, one hex ref per line",
			Description: "Commits are indexed by set, in the order the store received them. Commits that name no set go under a placeholder set. Nothing is indexed if any ref is not a commit, is tombstoned or is already indexed.",
			Flags: []cli.Flag{
				cli.StringFlag{Name: "refs-file", Usage: "file of commit refs, one hex ref per line"},
				cli.BoolFlag{Name: "dry-run", Usage: "report what would be indexed without writing anything"},
			},
			Action: commitsAction,
		},
	},
}

func commitsAction(c *cli.Context) {
	name := c.String("refs-file")
	if name == "" {
		common.Fatalf("--refs-file is required")
	}

	file, err := os.Open(name)
	if err != nil {
		common.Fatal(err)
	}

	refs, err := index.ReadRefs(file)
	file.Close()
	if err != nil {
		common.Fatalf("%s: %v", name, err)
	}

	repo := common.OpenRepo(c)
	defer common.CloseRepo(repo)

	x := repo.Index
	defer x.Close()

	indexer, ok := x.(index.CommitIndexer)
	if !ok {
		common.Fatalf("Index %T cannot index single commits", x)
	}

	dryRun := c.Bool("dry-run")

	sets, err := indexer.IndexCommits(common.Context(c), refs, dryRun)
	found := make([]views.IndexedSetView, len(sets))
	for i, s := range sets {
		found[i] = common.View.IndexedSet(s)
	}

	common.Result(found, func() { logSets(sets, dryRun) })

	if err != nil {
		common.Fatal(err)
	}
}

// logSets prints what IndexCommits did, or on a dry run would do, per set.
func logSets(sets []index.IndexedSet, dryRun bool) {
	for _, s := range sets {
		log.Printf("Set %q (id %d, new: %t, reopened: %t, placeholder: %t): %d commits received %s to %s, chained: %t",
			s.Set, s.SetID, s.Created, s.Reopened, s.Placeholder, s.Commits, s.Oldest.Format("2006-01-02 15:04:05.000000"), s.Newest.Format("2006-01-02 15:04:05.000000"), s.Chained)

		if !dryRun {
			log.Printf("  indexed %d, %d of them received before the set's newest, %d a microsecond after a tie", s.Indexed, s.Late, s.Tied)
		}
	}
}
