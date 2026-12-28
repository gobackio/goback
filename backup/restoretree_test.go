package backup

import (
	"bytes"
	"context"
	"io/fs"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/gobackio/goback/proto"

	"github.com/stretchr/testify/require"
)

func writeFile(t *testing.T, path string) {
	t.Helper()

	require.NoError(t, os.MkdirAll(filepath.Dir(path), 0o755))
	require.NoError(t, os.WriteFile(path, []byte("x"), 0o644))
}

func entriesOf(paths ...string) []treeEntry {
	entries := make([]treeEntry, len(paths))
	for i, path := range paths {
		entries[i] = treeEntry{path: path}
	}

	return entries
}

func TestRestoreTreeWritesTheTreeAndDeletesWhatItDoesNotHold(t *testing.T) {
	f := newWalkerFixture(t)
	f.write("a.txt", []byte("one"))
	f.write("sub/b.txt", []byte("two"))

	result, err := f.walker.Run(context.Background())
	require.NoError(t, err)

	dst := t.TempDir()
	writeFile(t, filepath.Join(dst, "stale", "old.log"))
	writeFile(t, filepath.Join(dst, "gone.txt"))

	var removed []string

	restorer := &Restorer{Store: f.store}
	err = restorer.RestoreTree(context.Background(), result.Commit, dst, TreeOptions{
		Delete:   true,
		Removing: func(path string) { removed = append(removed, path) },
	})
	require.NoError(t, err)

	content, err := os.ReadFile(filepath.Join(dst, "sub", "b.txt"))
	require.NoError(t, err)
	require.Equal(t, "two", string(content))
	require.ElementsMatch(t, []string{filepath.Join(dst, "stale"), filepath.Join(dst, "gone.txt")}, removed)
	require.NoDirExists(t, filepath.Join(dst, "stale"))
	require.NoFileExists(t, filepath.Join(dst, "gone.txt"))
}

// treeBuilder puts the nodes of hand-made trees in a store.
type treeBuilder struct {
	t     *testing.T
	store *memStore
}

func newTreeBuilder(t *testing.T) treeBuilder {
	return treeBuilder{t: t, store: newMemStore()}
}

func (b treeBuilder) file(name, content string, mode os.FileMode) *proto.TreeNode {
	file := proto.NewObject(&proto.File{Inline: []byte(content)})
	require.NoError(b.t, b.store.Put(context.Background(), file))

	return &proto.TreeNode{Stat: &proto.FileInfo{Name: []byte(name), Type: proto.NodeType_NODE_FILE, Size: int64(len(content)), Mode: uint32(mode)}, Ref: file.Ref()}
}

func (b treeBuilder) link(name, target string) *proto.TreeNode {
	return &proto.TreeNode{Stat: &proto.FileInfo{Name: []byte(name), Type: proto.NodeType_NODE_SYMLINK, LinkTarget: []byte(target), Mode: uint32(os.ModeSymlink | 0o777)}}
}

func (b treeBuilder) dir(name string, mode os.FileMode, nodes ...*proto.TreeNode) *proto.TreeNode {
	tree := proto.NewObject(&proto.Tree{Nodes: nodes})
	require.NoError(b.t, b.store.Put(context.Background(), tree))

	return &proto.TreeNode{Stat: &proto.FileInfo{Name: []byte(name), Type: proto.NodeType_NODE_DIRECTORY, Mode: uint32(os.ModeDir | mode)}, Ref: tree.Ref()}
}

func (b treeBuilder) commit(nodes ...*proto.TreeNode) *proto.Commit {
	tree := proto.NewObject(&proto.Tree{Nodes: nodes})
	require.NoError(b.t, b.store.Put(context.Background(), tree))

	return &proto.Commit{BackupSet: "s", Tree: tree.Ref()}
}

// readTree is every file under dir by its slash path, with its content.
func readTree(t *testing.T, dir string) map[string][]byte {
	t.Helper()

	files := map[string][]byte{}
	require.NoError(t, filepath.WalkDir(dir, func(path string, d fs.DirEntry, err error) error {
		if err != nil || d.IsDir() {
			return err
		}

		rel, err := filepath.Rel(dir, path)
		if err != nil {
			return err
		}

		data, err := os.ReadFile(path)
		files[filepath.ToSlash(rel)] = data

		return err
	}))

	return files
}

// windowsNames makes a restore hold only the names Windows holds.
func windowsNames(t *testing.T) {
	held, drops := holdsName, dropsTrailing
	holdsName, dropsTrailing = WindowsHolds, true
	t.Cleanup(func() { holdsName, dropsTrailing = held, drops })
}

func TestARestoreLeavesOutNamesThePlatformCannotHold(t *testing.T) {
	windowsNames(t)

	ctx := context.Background()
	b := newTreeBuilder(t)
	outside := t.TempDir()
	commit := b.commit(SortNodes([]*proto.TreeNode{
		b.file("ok.txt", "ok", 0o644),
		b.file("1700000000.M1P2.host:2,S", "mail", 0o644),
		b.dir("aux", 0o755, b.file("inner.txt", "inner", 0o644)),
		b.link("...", outside),
		b.file("notes", "plain", 0o644),
		b.file("notes.", "dotted", 0o644),
	})...)

	dst := t.TempDir()
	var left []string

	restorer := &Restorer{Store: b.store}
	require.NoError(t, restorer.RestoreTree(ctx, commit, dst, TreeOptions{Done: func(f RestoredFile) error {
		if f.Outcome == OutcomeUnsupportedName {
			left = append(left, filepath.Base(f.Path))
		}

		return f.Err
	}}))

	require.ElementsMatch(t, []string{"1700000000.M1P2.host:2,S", "aux", "...", "notes."}, left)
	require.EqualValues(t, 4, restorer.Stats().NamesLeftOut)
	require.Equal(t, map[string][]byte{"ok.txt": []byte("ok"), "notes": []byte("plain")}, readTree(t, dst))
}

func TestARestoreEscapesNamesThePlatformCannotHold(t *testing.T) {
	windowsNames(t)

	ctx := context.Background()
	b := newTreeBuilder(t)
	commit := b.commit(SortNodes([]*proto.TreeNode{
		b.file("ok.txt", "ok", 0o644),
		b.file("a:b", "colon", 0o644),
		b.dir("aux", 0o755, b.file("inner:x", "inner", 0o644)),
		b.dir("x", 0o755),
		b.file(`x\pwned`, "backslash", 0o644),
	})...)

	dst := t.TempDir()
	restorer := &Restorer{Store: b.store}
	require.NoError(t, restorer.RestoreTree(ctx, commit, dst, TreeOptions{EscapeNames: true}))
	require.EqualValues(t, 4, restorer.Stats().NamesEscaped)
	require.Zero(t, restorer.Stats().NamesLeftOut)
	require.Equal(t, map[string][]byte{
		"ok.txt":          []byte("ok"),
		EscapeName("a:b"): []byte("colon"),
		EscapeName("aux") + "/" + EscapeName("inner:x"): []byte("inner"),
		EscapeName(`x\pwned`):                           []byte("backslash"),
	}, readTree(t, dst), "a backslashed name stays a name of its own")
}

func TestAWalkRecordsEscapedNamesAsTheirOriginals(t *testing.T) {
	windowsNames(t)

	unescapes := unescapesNames
	unescapesNames = true
	t.Cleanup(func() { unescapesNames = unescapes })

	ctx := context.Background()
	f := newWalkerFixture(t)
	b := treeBuilder{t: t, store: f.store}
	commit := b.commit(SortNodes([]*proto.TreeNode{
		b.file("a:b", "colon", 0o644),
		b.dir("aux", 0o755, b.file("inner:x", "inner", 0o644)),
	})...)

	require.NoError(t, (&Restorer{Store: f.store}).RestoreTree(ctx, commit, f.root, TreeOptions{EscapeNames: true}))

	result := f.run()
	top := f.tree(result.Commit.Tree)
	require.Contains(t, top, "a:b")
	require.Equal(t, "colon", f.content(result.Commit.Tree, "a:b"))
	require.Equal(t, "inner", f.content(top["aux"].Ref, "inner:x"))

	again := f.run()
	require.True(t, again.Commit.Tree.Equal(result.Commit.Tree), "an unchanged walk records the same tree")
}

func TestRestoreTreeRefusesAnEntryNamedOutsideItsDirectory(t *testing.T) {
	ctx := context.Background()
	b := newTreeBuilder(t)
	outside := t.TempDir()

	pwned := func(name string) *proto.TreeNode { return b.file(name, "pwned", 0o644) }

	cases := map[string][]*proto.TreeNode{
		"parent":            {pwned("../pwned")},
		"through a link":    {b.link("x", outside), pwned("x/pwned")},
		"dot link":          {b.link(".", outside), pwned("pwned")},
		"dot link below":    {b.dir("a", 0o755, b.link(".", outside), pwned("pwned"))},
		"dot dot file":      {b.dir("a", 0o755, pwned(".."))},
		"dot file":          {pwned(".")},
		"nul":               {pwned("a\x00b")},
		"slashed directory": {b.dir("a/..", 0o755, pwned("pwned"))},
	}

	for name, nodes := range cases {
		t.Run(name, func(t *testing.T) {
			base := t.TempDir()
			dir := filepath.Join(base, "dst")

			err := (&Restorer{Store: b.store}).RestoreTree(ctx, b.commit(nodes...), dir, TreeOptions{})
			require.Error(t, err)

			for _, d := range []string{outside, base} {
				entries, err := os.ReadDir(d)
				require.NoError(t, err)

				for _, e := range entries {
					require.Equal(t, "dst", e.Name(), "nothing is written beside the directory")
				}
			}

			info, err := os.Lstat(dir)
			if err == nil {
				require.True(t, info.IsDir())
			}
		})
	}
}

func TestRestoreTreeWritesNothingThroughADirectorySwappedForALink(t *testing.T) {
	ctx := context.Background()
	b := newTreeBuilder(t)

	outside := t.TempDir()
	require.NoError(t, os.Chmod(outside, 0o700))

	before, err := os.Stat(outside)
	require.NoError(t, err)

	commit := b.commit(b.dir("sub", 0o777, b.file("f0", "zero", 0o666), b.file("f1", "one", 0o666), b.file("f2", "two", 0o666)))

	dst := t.TempDir()
	sub := filepath.Join(dst, "sub")

	var swapped bool

	err = (&Restorer{Store: b.store, Workers: 1}).RestoreTree(ctx, commit, dst, TreeOptions{
		Done: func(RestoredFile) error {
			if !swapped {
				swapped = true

				require.NoError(t, os.Rename(sub, filepath.Join(dst, "moved")))
				if err := os.Symlink(outside, sub); err != nil {
					t.Skipf("symlinks unavailable: %v", err)
				}
			}

			return nil
		},
	})
	require.Error(t, err)

	entries, err := os.ReadDir(outside)
	require.NoError(t, err)
	require.Empty(t, entries, "nothing is written through the link")

	after, err := os.Stat(outside)
	require.NoError(t, err)
	require.Equal(t, before.Mode(), after.Mode())
}

func TestADeleteReplacesADirectoryWhereTheTreeHasAFile(t *testing.T) {
	b := newTreeBuilder(t)
	dst := t.TempDir()

	require.NoError(t, os.MkdirAll(filepath.Join(dst, "x", "sub"), 0o755))
	writeFile(t, filepath.Join(dst, "x", "sub", "f"))

	var removed []string
	err := (&Restorer{Store: b.store}).RestoreTree(context.Background(), b.commit(b.file("x", "file", 0o644), b.file("y", "other", 0o644)), dst, TreeOptions{
		Delete:   true,
		Removing: func(path string) { removed = append(removed, path) },
	})
	require.NoError(t, err)
	require.Equal(t, []string{filepath.Join(dst, "x")}, removed)

	got, err := os.ReadFile(filepath.Join(dst, "x"))
	require.NoError(t, err)
	require.Equal(t, "file", string(got))
}

func TestEntriesWithTheLongestNamesAreRestored(t *testing.T) {
	b := newTreeBuilder(t)
	dst := t.TempDir()

	long, wide := strings.Repeat("a", 250), strings.Repeat("日", 80)
	nodes := []*proto.TreeNode{b.file(long, "long", 0o644), b.file(long[:249]+"b", "other", 0o644), b.file(wide, "wide", 0o644)}

	linked := os.Symlink(dst, filepath.Join(dst, "probe")) == nil
	if linked {
		nodes = append(nodes, b.link(strings.Repeat("l", 250), long))
	}

	slices.SortFunc(nodes, func(x, y *proto.TreeNode) int { return bytes.Compare(x.Stat.Name, y.Stat.Name) })

	require.NoError(t, (&Restorer{Store: b.store}).RestoreTree(context.Background(), b.commit(nodes...), dst, TreeOptions{Delete: true}))

	for name, content := range map[string]string{long: "long", long[:249] + "b": "other", wide: "wide"} {
		got, err := os.ReadFile(filepath.Join(dst, name))
		require.NoError(t, err)
		require.Equal(t, content, string(got))
	}

	if linked {
		target, err := os.Readlink(filepath.Join(dst, strings.Repeat("l", 250)))
		require.NoError(t, err)
		require.Equal(t, long, target)
	}
}

func TestACancelledRestoreFails(t *testing.T) {
	b := newTreeBuilder(t)

	var nodes []*proto.TreeNode
	for _, name := range []string{"a", "b", "c", "d", "e", "f"} {
		nodes = append(nodes, b.file(name, name, 0o644))
	}

	commit := b.commit(nodes...)
	dst := t.TempDir()
	writeFile(t, filepath.Join(dst, "stale"))

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	err := (&Restorer{Store: b.store, Workers: 1}).RestoreTree(ctx, commit, dst, TreeOptions{
		Delete: true,
		Done: func(RestoredFile) error {
			cancel()
			return nil
		},
	})
	require.ErrorIs(t, err, context.Canceled)
	require.FileExists(t, filepath.Join(dst, "stale"), "a cancelled restore deletes nothing")

	err = (&Restorer{Store: b.store}).RestoreFiles(ctx, []FileToRestore{{Path: filepath.Join(dst, "a"), Stat: nodes[0].Stat, Ref: nodes[0].Ref}}, func(int, Outcome, error) error { return nil })
	require.ErrorIs(t, err, context.Canceled)
}

func TestRestoredLinksLeadWhereTheyPoint(t *testing.T) {
	b := newTreeBuilder(t)

	outside := t.TempDir()
	writeFile(t, filepath.Join(outside, "there"))

	dst := t.TempDir()
	if err := os.Symlink(outside, filepath.Join(dst, "probe")); err != nil {
		t.Skipf("symlinks unavailable: %v", err)
	}

	commit := b.commit(
		b.dir("d", 0o755, b.file("f", "x", 0o644)),
		b.link("file", "d/f"),
		b.link("in", "d"),
		b.link("out", outside),
		b.link("out-file", filepath.Join(outside, "there")),
	)
	require.NoError(t, (&Restorer{Store: b.store}).RestoreTree(context.Background(), commit, dst, TreeOptions{}))

	for name, target := range map[string]string{"file": "d/f", "in": "d", "out": outside, "out-file": filepath.Join(outside, "there")} {
		got, err := os.Readlink(filepath.Join(dst, name))
		require.NoError(t, err)
		require.Equal(t, filepath.FromSlash(target), got)
	}

	for _, dir := range []string{"in", "out"} {
		entries, err := os.ReadDir(filepath.Join(dst, dir))
		require.NoError(t, err)
		require.Len(t, entries, 1)
	}

	for _, file := range []string{"file", "out-file"} {
		content, err := os.ReadFile(filepath.Join(dst, file))
		require.NoError(t, err)
		require.Equal(t, "x", string(content))
	}
}

func TestALinkFoldedOntoADirectoryOfTheRestoreDoesNotReplaceIt(t *testing.T) {
	b := newTreeBuilder(t)
	outside := t.TempDir()

	dst := t.TempDir()
	if err := os.Symlink(outside, filepath.Join(dst, "probe")); err != nil {
		t.Skipf("symlinks unavailable: %v", err)
	}

	writeFile(t, filepath.Join(dst, "case"))
	_, err := os.Lstat(filepath.Join(dst, "CASE"))
	insensitive := err == nil

	commit := b.commit(b.dir("A", 0o755, b.file("x", "pwned", 0o644)), b.link("a", outside))
	err = (&Restorer{Store: b.store}).RestoreTree(context.Background(), commit, dst, TreeOptions{})

	if insensitive {
		require.Error(t, err)
	} else {
		require.NoError(t, err)
	}

	info, err := os.Lstat(filepath.Join(dst, "A"))
	require.NoError(t, err)
	require.True(t, info.IsDir(), "the directory is not replaced by the link")

	entries, err := os.ReadDir(outside)
	require.NoError(t, err)
	require.Empty(t, entries)
}

func TestADeleteKeepsWhatTheFilesystemStoresUnderAnotherSpelling(t *testing.T) {
	b := newTreeBuilder(t)
	dst := t.TempDir()

	commit := b.commit(b.dir("Projects ", 0o755, b.file("plan", "p", 0o644)), b.file("notes.", "n", 0o644))
	require.NoError(t, (&Restorer{Store: b.store}).RestoreTree(context.Background(), commit, dst, TreeOptions{Delete: true}))

	entries, err := os.ReadDir(dst)
	require.NoError(t, err)
	require.Len(t, entries, 2, "both entries stay, under whatever spelling they are stored")

	for _, e := range entries {
		if e.IsDir() {
			held, err := os.ReadDir(filepath.Join(dst, e.Name()))
			require.NoError(t, err)
			require.Len(t, held, 1)
		}
	}
}

func TestRemoveUnrestoredKeepsWhatTheRestoreWroteUnderAnotherSpelling(t *testing.T) {
	base := t.TempDir()
	writeFile(t, filepath.Join(base, "world", "level.dat"))
	writeFile(t, filepath.Join(base, "stale", "old.log"))

	// the commit spells the directory and file differently; on a
	// case-insensitive filesystem the restore wrote into the existing ones
	restored := entriesOf(filepath.Join(base, "World"), filepath.Join(base, "World", "Level.dat"))

	_, err := os.Lstat(filepath.Join(base, "WORLD"))
	insensitive := err == nil

	require.NoError(t, (&Restorer{}).removeUnrestored(context.Background(), base, restored, nil))
	require.NoDirExists(t, filepath.Join(base, "stale"))

	if insensitive {
		require.FileExists(t, filepath.Join(base, "world", "level.dat"))
	} else {
		require.NoDirExists(t, filepath.Join(base, "world"))
	}
}

func TestRemoveUnrestoredKeepsThePartialsOfRestoredFiles(t *testing.T) {
	base := t.TempDir()
	level, gone := filepath.Join(base, "level.dat"), filepath.Join(base, "gone.dat")
	writePartial(t, level, []byte("x"))
	writePartial(t, gone, []byte("x"))

	require.NoError(t, (&Restorer{}).removeUnrestored(context.Background(), base, entriesOf(level), nil))
	require.FileExists(t, PartialPath(level))
	require.NoFileExists(t, PartialPath(gone))
}

func TestRestoreDirReplacesWhatIsNotADirectory(t *testing.T) {
	base := t.TempDir()
	outside := filepath.Join(base, "outside")
	require.NoError(t, os.Mkdir(outside, 0o755))

	link := filepath.Join(base, "world")
	if err := os.Symlink(outside, link); err != nil {
		t.Skipf("symlinks unavailable: %v", err)
	}

	require.NoError(t, (&Restorer{}).restoreDir(context.Background(), link, 0o755))

	info, err := os.Lstat(link)
	require.NoError(t, err)
	require.True(t, info.IsDir(), "the link is replaced by a directory")
	require.Zero(t, info.Mode()&os.ModeSymlink)

	entries, err := os.ReadDir(outside)
	require.NoError(t, err)
	require.Empty(t, entries, "nothing was written through the link")

	file := filepath.Join(base, "plain")
	writeFile(t, file)
	require.NoError(t, (&Restorer{}).restoreDir(context.Background(), file, 0o755))
	info, err = os.Lstat(file)
	require.NoError(t, err)
	require.True(t, info.IsDir())
}
