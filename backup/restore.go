package backup

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"runtime"
	"sort"
	"sync"
	"sync/atomic"
	"time"

	"github.com/gobackio/goback/backup/blobcache"
	"github.com/gobackio/goback/backup/chunker"
	"github.com/gobackio/goback/backup/storekey"
	"github.com/gobackio/goback/proto"

	"github.com/pkg/errors"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
	"golang.org/x/sync/errgroup"
	"golang.org/x/sync/semaphore"
)

// OverwriteMode says how an existing destination file is treated.
type OverwriteMode int

const (
	// OverwriteAlways hashes every part of the existing file and rewrites
	// the ones that differ.
	OverwriteAlways OverwriteMode = iota
	// OverwriteIfChanged trusts a size and mtime match and leaves such a
	// file unread.
	OverwriteIfChanged
)

// String is the mode's name, as ParseOverwriteMode reads it.
func (m OverwriteMode) String() string {
	if m == OverwriteIfChanged {
		return "if-changed"
	}

	return "always"
}

// ParseOverwriteMode reads "always" or "if-changed".
func ParseOverwriteMode(name string) (OverwriteMode, error) {
	switch name {
	case "always":
		return OverwriteAlways, nil
	case "if-changed":
		return OverwriteIfChanged, nil
	}

	return 0, fmt.Errorf("unknown overwrite mode %q: use always or if-changed", name)
}

// Outcome is what RestoreFile did with one file.
type Outcome int

const (
	// OutcomeWritten means the file was written.
	OutcomeWritten Outcome = iota
	// OutcomeUnchanged means the destination already held every part and
	// only its stat was applied.
	OutcomeUnchanged
	// OutcomeSkipped means the destination matched by size and mtime under
	// OverwriteIfChanged and was left unread.
	OutcomeSkipped
	// OutcomeWouldWrite means a dry run would have written the file.
	OutcomeWouldWrite
	// OutcomeSalvaged means the file was written with holes where parts
	// could not be read.
	OutcomeSalvaged
	// OutcomeCloudOnly means the file was left out: its content was only in
	// a cloud sync service whenever it was backed up, and was never read.
	OutcomeCloudOnly
	// OutcomeLost means the entry was left out: the store lost its content.
	OutcomeLost
	// OutcomeLinked means the file was made a hard link to another file the
	// restore wrote, as the backup recorded it.
	OutcomeLinked
	// OutcomeUnsupportedName means the entry, with all it holds, was left
	// out: this platform cannot hold its name, or it is StagingDir.
	OutcomeUnsupportedName
)

// A Hole is a range of a salvaged file that no source could fill; the
// restored file holds zeroes there.
type Hole struct {
	Path   string
	Offset int64
	Length int64
	// Ref is the part that could not be read.
	Ref *proto.Ref
}

// String implements fmt.Stringer.
func (o Outcome) String() string {
	switch o {
	case OutcomeWritten:
		return "written"
	case OutcomeUnchanged:
		return "unchanged"
	case OutcomeSkipped:
		return "skipped"
	case OutcomeWouldWrite:
		return "would write"
	case OutcomeSalvaged:
		return "salvaged"
	case OutcomeCloudOnly:
		return "cloud only"
	case OutcomeLost:
		return "lost"
	case OutcomeLinked:
		return "linked"
	case OutcomeUnsupportedName:
		return "unsupported name"
	}

	return "unknown"
}

// RestoreStats counts what a Restorer did and where the bytes came from.
type RestoreStats struct {
	Files     int64 `json:"files"`
	Written   int64 `json:"written"`
	Unchanged int64 `json:"unchanged"`
	Skipped   int64 `json:"skipped"`
	// Salvaged counts files written with holes, and MissingBytes the bytes
	// of those holes.
	Salvaged     int64 `json:"salvaged"`
	MissingBytes int64 `json:"missing_bytes"`
	// Unsupported counts the symlinks left out of a tree that cannot hold
	// them.
	Unsupported int64 `json:"unsupported"`
	// SecurityLeftOut counts the security descriptors left out without an
	// elevated administrator or on a tree that cannot hold them, and
	// StreamsLeftOut the alternate data streams left out on such a tree.
	SecurityLeftOut int64 `json:"security_left_out"`
	StreamsLeftOut  int64 `json:"streams_left_out"`
	// Owned counts the entries given the owner Owner says, and
	// OwnersLeftOut those that kept the restoring user's because their
	// recorded user or group has no account here and no id stands in.
	Owned         int64 `json:"owned"`
	OwnersLeftOut int64 `json:"owners_left_out"`
	// XattrsLeftOut counts the extended attributes, and FlagsLeftOut the
	// entries' file flags, that the tree or the restoring user could not
	// set.
	XattrsLeftOut int64 `json:"xattrs_left_out"`
	FlagsLeftOut  int64 `json:"flags_left_out"`
	// Linked counts the files made hard links to another file the restore
	// wrote.
	Linked int64 `json:"linked"`
	// SetIDLeftOut counts the files restored without their recorded
	// setuid or setgid bits because they were not given their owner.
	SetIDLeftOut int64 `json:"setid_left_out"`
	// CloudOnly counts the files left out because their content was only
	// in a cloud sync service when they were backed up.
	CloudOnly int64 `json:"cloud_only"`
	// Lost counts the entries left out because the store lost them, and
	// PartialDirs the directories that lost entries, names and all, with
	// a part of their listing, so those entries go uncounted.
	Lost        int64 `json:"lost"`
	PartialDirs int64 `json:"partial_dirs"`
	// MetadataLost counts the entries restored without the security
	// descriptor, streams or extended attributes the store lost.
	MetadataLost int64 `json:"metadata_lost"`
	// NamesLeftOut counts the entries left out, with all they hold,
	// because this platform cannot hold their names, and NamesEscaped
	// those restored under EscapeName's name instead.
	NamesLeftOut int64 `json:"names_left_out"`
	NamesEscaped int64 `json:"names_escaped"`

	BytesFromDestination int64 `json:"bytes_from_destination"`
	BytesFromSeeds       int64 `json:"bytes_from_seeds"`
	// BytesFromRestored counts the bytes copied from files the restore
	// had already written rather than fetched again.
	BytesFromRestored int64 `json:"bytes_from_restored"`
	BytesFromCache    int64 `json:"bytes_from_cache"`
	BytesFromStore    int64 `json:"bytes_from_store"`
}

// DefaultRestoreWorkers is how much of a restore runs at once when nothing
// says otherwise: twice the cpu count and at least 32, since a file spends
// most of its time waiting on the store or on the disk rather than on a
// core.
func DefaultRestoreWorkers() int { return max(32, 2*runtime.NumCPU()) }

// DefaultReadAhead is how many bytes of parts a restore reads from a
// RecordReader at once when nothing says otherwise.
const DefaultReadAhead = 512 << 20

// recordBatch bounds the bytes of the neighbouring parts one ReadRecords
// call asks for.
const recordBatch = 16 << 20

var (
	restoreMeter = otel.Meter("goback.io/backup")
	restoreBytes = mustInstrument(restoreMeter.Int64Counter("goback.backup.restore.bytes", metric.WithDescription("bytes of restored files by source"), metric.WithUnit("By")))
	restoreFiles = mustInstrument(restoreMeter.Int64Counter("goback.backup.restore.files", metric.WithDescription("restored files by outcome")))

	keySource  = attribute.Key("source")
	keyOutcome = attribute.Key("outcome")
)

func mustInstrument[T any](instrument T, err error) T {
	if err != nil {
		panic(err)
	}

	return instrument
}

// Restorer writes files from the store, taking every part it can from the
// destination file, the seeds, the files it has already written and the
// blob cache before the network, so a part many files hold is fetched once.
// Local bytes are used only after they hash to the recorded ref.
type Restorer struct {
	Store ObjectStore
	Key   *storekey.Key
	// FS is the tree restored into; nil is the local disk.
	FS WriteFS

	// Seeds, when set, also records what the restore writes; without it
	// the restorer keeps a map of its own.
	Seeds *SeedMap
	Cache *blobcache.Cache

	// Workers bounds how much of a restore runs at once, files and the
	// parts of one; 0 means DefaultRestoreWorkers.
	Workers int
	// ReadAhead bounds the bytes of parts read from a store that is a
	// RecordReader at once, across every file of the restore, and apart
	// from those the bytes of the small files read together from a
	// FilesReader; 0 means DefaultReadAhead.
	ReadAhead int64
	Overwrite OverwriteMode
	// Verify rehashes every written file before it is renamed into place.
	Verify bool
	// DryRun reports what would change and writes nothing.
	DryRun bool
	// Salvage writes a file whose parts cannot all be read, leaving the
	// unreadable ranges as zeroes, instead of failing it.
	Salvage bool
	// Rechunk cuts a destination on the local disk that does not match at
	// the recorded offsets with the backup's chunker, so parts that only
	// moved are taken from it instead of the network. It costs a read of
	// the file.
	Rechunk bool
	// OnHole, when set, is called for every hole a salvaged file was left
	// with, possibly from several goroutines at once.
	OnHole func(Hole)
	// Owner says whose the entries the restore writes become; the zero
	// Owner leaves them to whoever runs it.
	Owner Owner

	stats    RestoreStats
	contents restoredContents
	// local is the local disk the restore writes when FS is nil or LocalFS
	local rootedFS

	accounts accounts
	once     sync.Once
	owners   *owners
	checkErr error
	// profile is the store's chunk profile, which rechunking cuts with
	profile chunker.Profile
	// parts locates every part the restore can copy rather than fetch
	parts   *SeedMap
	staging staging

	budgetOnce sync.Once
	budget     *semaphore.Weighted
	capacity   int64
	groupsOnce sync.Once
	groups     *semaphore.Weighted
}

// Stats returns what the restorer has done so far.
func (r *Restorer) Stats() RestoreStats {
	return RestoreStats{
		Files:                atomic.LoadInt64(&r.stats.Files),
		Written:              atomic.LoadInt64(&r.stats.Written),
		Unchanged:            atomic.LoadInt64(&r.stats.Unchanged),
		Skipped:              atomic.LoadInt64(&r.stats.Skipped),
		Salvaged:             atomic.LoadInt64(&r.stats.Salvaged),
		MissingBytes:         atomic.LoadInt64(&r.stats.MissingBytes),
		Unsupported:          atomic.LoadInt64(&r.stats.Unsupported),
		SecurityLeftOut:      atomic.LoadInt64(&r.stats.SecurityLeftOut),
		StreamsLeftOut:       atomic.LoadInt64(&r.stats.StreamsLeftOut),
		Owned:                atomic.LoadInt64(&r.stats.Owned),
		OwnersLeftOut:        atomic.LoadInt64(&r.stats.OwnersLeftOut),
		XattrsLeftOut:        atomic.LoadInt64(&r.stats.XattrsLeftOut),
		FlagsLeftOut:         atomic.LoadInt64(&r.stats.FlagsLeftOut),
		Linked:               atomic.LoadInt64(&r.stats.Linked),
		SetIDLeftOut:         atomic.LoadInt64(&r.stats.SetIDLeftOut),
		CloudOnly:            atomic.LoadInt64(&r.stats.CloudOnly),
		Lost:                 atomic.LoadInt64(&r.stats.Lost),
		PartialDirs:          atomic.LoadInt64(&r.stats.PartialDirs),
		MetadataLost:         atomic.LoadInt64(&r.stats.MetadataLost),
		NamesLeftOut:         atomic.LoadInt64(&r.stats.NamesLeftOut),
		NamesEscaped:         atomic.LoadInt64(&r.stats.NamesEscaped),
		BytesFromDestination: atomic.LoadInt64(&r.stats.BytesFromDestination),
		BytesFromSeeds:       atomic.LoadInt64(&r.stats.BytesFromSeeds),
		BytesFromRestored:    atomic.LoadInt64(&r.stats.BytesFromRestored),
		BytesFromCache:       atomic.LoadInt64(&r.stats.BytesFromCache),
		BytesFromStore:       atomic.LoadInt64(&r.stats.BytesFromStore),
	}
}

func (r *Restorer) countBytes(ctx context.Context, counter *int64, source string, n int64) {
	atomic.AddInt64(counter, n)
	restoreBytes.Add(ctx, n, metric.WithAttributes(keySource.String(source)))

	if written, ok := ctx.Value(writtenKey{}).(func(int64)); ok {
		written(n)
	}
}

// countSparse hands the length of a hole, which no source sends, to
// what WithWritten set.
func (r *Restorer) countSparse(ctx context.Context, n int64) {
	if written, ok := ctx.Value(writtenKey{}).(func(int64)); ok {
		written(n)
	}
}

type writtenKey struct{}

// WithWritten makes a RestoreFile called with the returned context hand
// written the size of each part as it lands in the file, from whichever
// source, possibly from several goroutines at once.
func WithWritten(ctx context.Context, written func(n int64)) context.Context {
	return context.WithValue(ctx, writtenKey{}, written)
}

func (r *Restorer) countFile(ctx context.Context, outcome Outcome) {
	atomic.AddInt64(&r.stats.Files, 1)

	switch outcome {
	case OutcomeWritten:
		atomic.AddInt64(&r.stats.Written, 1)
	case OutcomeUnchanged:
		atomic.AddInt64(&r.stats.Unchanged, 1)
	case OutcomeSkipped:
		atomic.AddInt64(&r.stats.Skipped, 1)
	case OutcomeLost:
		atomic.AddInt64(&r.stats.Lost, 1)
	case OutcomeLinked:
		atomic.AddInt64(&r.stats.Linked, 1)
	}

	restoreFiles.Add(ctx, 1, metric.WithAttributes(keyOutcome.String(outcome.String())))
}

func (r *Restorer) fs() WriteFS {
	switch r.FS.(type) {
	case nil, LocalFS, *LocalFS:
		return &r.local
	}

	return r.FS
}

// confine makes every path under dir, which exists, reached without
// following a symlink to outside it until release is called, on the
// local disk.
func (r *Restorer) confine(dir string) (release func(), err error) {
	local, ok := r.fs().(*rootedFS)
	if !ok {
		return func() {}, nil
	}

	return local.confine(dir)
}

// check refuses, before anything is written, what the tree restored into
// cannot honour.
func (r *Restorer) check(ctx context.Context) error {
	if _, ok := r.fs().(RandomWriteFS); r.Verify && !ok {
		return errors.Errorf("verifying needs a tree that is read back, which %T is not", r.fs())
	}

	r.once.Do(func() {
		r.owners, r.checkErr = r.resolveOwners()
		if r.checkErr == nil {
			r.profile, r.checkErr = StoreProfile(ctx, r.Store)
		}

		r.parts = r.Seeds
		if r.parts == nil {
			r.parts = NewSeedMap(r.Key, r.profile)
		}
	})

	return r.checkErr
}

func (r *Restorer) workers() int {
	if r.Workers > 0 {
		return r.Workers
	}

	return DefaultRestoreWorkers()
}

// readBudget is the restore's shared allowance of part bytes in flight.
func (r *Restorer) readBudget() (*semaphore.Weighted, int64) {
	r.budgetOnce.Do(func() {
		r.capacity = r.ReadAhead
		if r.capacity <= 0 {
			r.capacity = DefaultReadAhead
		}

		r.budget = semaphore.NewWeighted(r.capacity)
	})

	return r.budget, r.capacity
}

// groupBudget is the restore's shared allowance of the bytes held by the
// small files it reads together, as large as readBudget's.
func (r *Restorer) groupBudget() (*semaphore.Weighted, int64) {
	_, capacity := r.readBudget()
	r.groupsOnce.Do(func() { r.groups = semaphore.NewWeighted(capacity) })

	return r.groups, capacity
}

// RestoreFile puts the file ref describes at path with the recorded mode
// and mtime, assembling it in a partial file in the StagingDir beside it
// and renaming into place. A failed restore leaves the partial file
// behind, and the next one takes every part from it that still hashes to
// its ref. On a tree that is no RandomWriteFS, the file is written front
// to back and neither the destination nor a partial file is read. A file
// the store lost, or whose content was only in the cloud and never backed
// up, leaves path as it is, with OutcomeLost or OutcomeCloudOnly.
func (r *Restorer) RestoreFile(ctx context.Context, path string, stat *proto.FileInfo, ref *proto.Ref) (Outcome, error) {
	outcome, err := r.restoreFile(ctx, path, stat, ref)
	if err != nil {
		return 0, err
	}

	return outcome, r.cleanStaging(ctx)
}

// restoreFile is RestoreFile leaving the staging directory in place.
func (r *Restorer) restoreFile(ctx context.Context, path string, stat *proto.FileInfo, ref *proto.Ref) (Outcome, error) {
	if err := r.check(ctx); err != nil {
		return 0, err
	}

	if stat.GetLost() {
		r.countFile(ctx, OutcomeLost)
		return OutcomeLost, nil
	}

	fsys := r.fs()
	random, ok := fsys.(RandomWriteFS)

	obj, err := r.Store.Get(ctx, ref)
	if err != nil {
		return 0, errors.Wrapf(err, "file %x", ref.Hash)
	}

	if obj.GetFile() == nil {
		return 0, errors.Errorf("object %x is not a file", ref.Hash)
	}

	reader := newFileReader(ctx, r.Store, obj.GetFile(), r.Key)
	if err := reader.measure(ctx); err != nil {
		return 0, err
	}

	// a placeholder carries the content an earlier backup read, if any
	if cloudOnly(stat) && reader.size() == 0 {
		atomic.AddInt64(&r.stats.CloudOnly, 1)
		return OutcomeCloudOnly, nil
	}

	existing, err := fsys.Lstat(ctx, path)
	hasFile := err == nil && existing.Mode().IsRegular()

	if hasFile && r.Overwrite == OverwriteIfChanged && existing.Size() == stat.Size && existing.ModTime().UnixNano() == stat.MtimeNs {
		changed, err := r.securityChanged(ctx, fsys, path, stat)
		if err != nil {
			return 0, err
		}

		if !changed {
			if err := r.dropPartial(ctx, path); err != nil {
				return 0, err
			}

			r.countFile(ctx, OutcomeSkipped)
			return OutcomeSkipped, nil
		}
	}

	if !ok {
		return r.streamFile(ctx, fsys, path, stat, reader)
	}

	var source io.ReaderAt
	var matched []bool

	if hasFile {
		source, err = openReaderAt(ctx, random, path)
		if err != nil {
			return 0, err
		}

		if closer, ok := source.(io.Closer); ok {
			defer closer.Close()
		}

		matched, err = r.verifyFile(ctx, source, existing.Size(), reader)
		if err != nil {
			return 0, err
		}

		if existing.Size() == reader.size() && allTrue(matched) {
			if err := r.dropPartial(ctx, path); err != nil {
				return 0, err
			}

			if !r.DryRun {
				if err := r.placeMeta(ctx, fsys, path, stat); err != nil {
					return 0, err
				}

				if err := r.recordWhole(ctx, path, reader, ref); err != nil {
					return 0, err
				}
			}

			r.countBytes(ctx, &r.stats.BytesFromDestination, "destination", reader.size())
			r.countFile(ctx, OutcomeUnchanged)

			return OutcomeUnchanged, nil
		}
	}

	if r.DryRun {
		r.countFile(ctx, OutcomeWouldWrite)
		return OutcomeWouldWrite, nil
	}

	local := r.rechunked(path, hasFile, matched)

	partial, staged, err := r.stage(ctx, path)
	if err != nil {
		return 0, errors.Wrapf(err, "restoring %s", path)
	}
	defer staged()

	tmp, err := openPartial(ctx, random, partial)
	if err != nil {
		return 0, err
	}

	partialSize := int64(-1)
	if info, err := tmp.Stat(); err == nil {
		partialSize = info.Size()
	}

	dst := r.target(tmp, partial, partialSize == 0)

	missing, err := r.assembleFile(ctx, dst, tmp, partialSize, source, reader, matched, local)
	if err == nil {
		err = r.settle(ctx, random, tmp, source, dst.file, partial, path, stat, reader, missing)
	} else {
		_ = tmp.Close()
	}

	if err != nil {
		return 0, errors.Wrapf(err, "restoring %s", path)
	}

	if dst.file != nil {
		r.parts.wrote(ref)
	}

	if len(missing) > 0 {
		if err := r.reportHoles(ctx, path, reader, missing); err != nil {
			return 0, errors.Wrapf(err, "restoring %s", path)
		}

		r.countFile(ctx, OutcomeSalvaged)

		return OutcomeSalvaged, nil
	}

	r.countFile(ctx, OutcomeWritten)

	return OutcomeWritten, nil
}

// runsInFlight is how many runs of a split file assemble at once.
const runsInFlight = 2

// assembleFile writes the file into dst, the partial file tmp, up to
// runsInFlight runs at once, and returns the ranges no source held. tmp
// held partialSize bytes before, or -1 when that is unknown; matched is
// verifyFile's for the destination source.
func (r *Restorer) assembleFile(ctx context.Context, dst target, tmp RandomFile, partialSize int64, source io.ReaderAt, reader *fileReader, matched []bool, local *SeedMap) (spans, error) {
	dst.runs = 1
	if len(reader.file.GetSplits()) > 0 {
		dst.runs = min(runsInFlight, r.workers())
	}

	ctx, cancel := context.WithCancel(ctx)
	defer cancel()

	type assembling struct {
		parts []*proto.FilePart
		lost  []int
		err   error
		done  chan struct{}
	}

	var (
		queue   []*assembling
		missing spans
		seen    int
		sparse  bool
	)

	// oldest waits for the run assembled longest and takes in its holes,
	// so the ranges come out in file order
	oldest := func() error {
		run := queue[0]
		queue = queue[1:]
		<-run.done

		for _, i := range run.lost {
			missing.add(run.parts[i])
		}

		return run.err
	}

	fail := func(err error) (spans, error) {
		cancel()
		for _, run := range queue {
			<-run.done
		}

		return nil, err
	}

	for parts, err := range reader.runs(ctx, 0) {
		if err != nil {
			return fail(err)
		}

		if len(queue) == dst.runs {
			if err := oldest(); err != nil {
				return fail(err)
			}
		}

		if !sparse && holed(parts) {
			markSparse(tmp)
			sparse = true
		}

		var runMatched []bool
		if matched != nil {
			if seen+len(parts) > len(matched) {
				return fail(errors.Errorf("file %x has more parts than when it was verified", reader.fileRef()))
			}

			runMatched = matched[seen : seen+len(parts)]
		}

		seen += len(parts)

		run := &assembling{parts: parts, done: make(chan struct{})}
		queue = append(queue, run)
		in := *reader

		go func() {
			defer close(run.done)

			run.lost, run.err = r.assemble(ctx, dst, source, &in, runMatched, r.verifyParts(tmp, partialSize, &in), local)
			if run.err == nil && !dst.empty {
				run.err = zeroHoles(tmp, &in, run.lost)
			}
		}()
	}

	for len(queue) > 0 {
		if err := oldest(); err != nil {
			return fail(err)
		}
	}

	return missing, nil
}

// spans are byte ranges of a file in order, none touching the next.
type spans []span

type span struct {
	offset, end uint64
}

// add takes in part, which lies past every part added before.
func (s *spans) add(part *proto.FilePart) {
	if n := len(*s); n > 0 && (*s)[n-1].end == part.Offset {
		(*s)[n-1].end += part.Length
		return
	}

	*s = append(*s, span{offset: part.Offset, end: part.Offset + part.Length})
}

func (s spans) size() int64 {
	var n uint64
	for _, sp := range s {
		n += sp.end - sp.offset
	}

	return int64(n)
}

// holds reports whether part lies within one of the ranges.
func (s spans) holds(part *proto.FilePart) bool {
	k := sort.Search(len(s), func(k int) bool { return s[k].end > part.Offset })

	return k < len(s) && s[k].offset <= part.Offset && part.Offset+part.Length <= s[k].end
}

// openReaderAt opens path to read at offsets, or returns nil when the
// tree's files are read only front to back.
func openReaderAt(ctx context.Context, fsys RandomWriteFS, path string) (io.ReaderAt, error) {
	file, err := fsys.Open(ctx, path)
	if err != nil {
		return nil, err
	}

	at, ok := file.(io.ReaderAt)
	if !ok {
		return nil, file.Close()
	}

	return at, nil
}

// settle cuts the assembled partial file to the file's size, rehashes it
// when Verify is set, applies stat and renames it over path, closing tmp
// and source, the destination it was read from, on the way. file, when
// set, is where the restore recorded the partial's parts.
func (r *Restorer) settle(ctx context.Context, fsys RandomWriteFS, tmp RandomFile, source io.ReaderAt, file *seedFile, partial, path string, stat *proto.FileInfo, reader *fileReader, missing spans) error {
	// the partial may be longer, from another version, or end in a hole
	err := tmp.Truncate(reader.size())

	if err == nil && r.Verify {
		err = r.verifyWritten(ctx, tmp, reader, missing)
	}

	if err == nil {
		err = tmp.Sync()
	}

	if closeErr := tmp.Close(); err == nil {
		err = closeErr
	}

	if err == nil {
		err = r.putStreams(ctx, fsys, partial, stat)
	}

	var mode os.FileMode
	if err == nil {
		mode, err = r.ownFile(ctx, fsys, partial, stat)
	}

	if err == nil {
		err = r.putXattrs(ctx, fsys, partial, stat)
	}

	if err == nil {
		err = setMeta(ctx, fsys, partial, mode, mtimeOf(stat))
	}

	// the file is never in place without its descriptor
	if err == nil {
		err = r.putDescriptor(ctx, fsys, partial, stat)
	}

	if closer, ok := source.(io.Closer); ok {
		// the destination must be closed before it is replaced
		_ = closer.Close()
	}

	if err == nil {
		if local, ok := fsys.(*rootedFS); ok && file != nil {
			// the map is held while the file moves, not while that is
			// made durable
			err = r.parts.move(file, path, func() error { return local.renameUnsynced(partial, path) })
			if err == nil {
				err = local.syncParent(path)
			}
		} else {
			err = fsys.Rename(ctx, partial, path)
		}
	}

	if err == nil {
		err = r.putAttributes(ctx, fsys, path, stat)
	}

	return err
}

// PartialPath is the file RestoreFile assembles path in on the local disk,
// in the StagingDir beside it.
func PartialPath(path string) string {
	return filepath.Join(filepath.Dir(path), StagingDir, filepath.Base(path))
}

// openPartial opens the partial file for writing, keeping what an earlier
// restore left in it; a partial left read-only by a failed rename is made
// writable, and anything there that is not a regular file is removed
// rather than written through.
func openPartial(ctx context.Context, fsys RandomWriteFS, name string) (RandomFile, error) {
	if info, err := fsys.Lstat(ctx, name); err == nil {
		switch {
		case !info.Mode().IsRegular():
			if err := fsys.Remove(ctx, name); err != nil {
				return nil, err
			}
		case info.Mode()&0o200 == 0:
			if err := fsys.Chmod(ctx, name, 0o600); err != nil {
				return nil, err
			}
		}
	}

	file, err := fsys.OpenFile(ctx, name)
	if !errors.Is(err, fs.ErrPermission) {
		return file, err
	}

	// the descriptor an earlier restore gave it may keep this one out
	if fsys.Remove(ctx, name) != nil {
		return nil, err
	}

	return fsys.OpenFile(ctx, name)
}

// dropPartial removes the partial file of a destination that turned out
// not to need writing.
func (r *Restorer) dropPartial(ctx context.Context, path string) error {
	if r.DryRun {
		return nil
	}

	partial, ok := r.stagedPartial(ctx, path)
	if !ok {
		return nil
	}

	return removeIfThere(ctx, r.fs(), partial)
}

// zeroHoles writes zeroes over the parts of the run a salvage went
// without, in a partial file that held something before.
func zeroHoles(tmp io.WriterAt, reader *fileReader, missing []int) error {
	for _, i := range missing {
		part := reader.parts[i]
		if _, err := tmp.WriteAt(make([]byte, part.Length), int64(part.Offset)); err != nil {
			return err
		}
	}

	return nil
}

// reportHoles counts the ranges a salvaged file went without and hands
// each part in them to OnHole.
func (r *Restorer) reportHoles(ctx context.Context, path string, reader *fileReader, missing spans) error {
	atomic.AddInt64(&r.stats.Salvaged, 1)
	atomic.AddInt64(&r.stats.MissingBytes, missing.size())

	if r.OnHole == nil {
		return nil
	}

	for parts, err := range reader.runs(ctx, missing[0].offset) {
		if err != nil {
			return err
		}

		for _, part := range parts {
			if missing.holds(part) {
				r.OnHole(Hole{Path: path, Offset: int64(part.Offset), Length: int64(part.Length), Ref: part.Ref})
			}
		}
	}

	return nil
}

// syncDir flushes a directory's entries; Windows has no directory fsync
// and its rename is already durable once the volume flushes.
func syncDir(dir string) error {
	if runtime.GOOS == "windows" {
		return nil
	}

	d, err := os.Open(dir)
	if err != nil {
		return err
	}
	defer d.Close()

	return d.Sync()
}

func allTrue(flags []bool) bool {
	for _, f := range flags {
		if !f {
			return false
		}
	}

	return true
}

func fileMode(stat *proto.FileInfo) os.FileMode {
	return os.FileMode(stat.GetMode())
}

func mtimeOf(stat *proto.FileInfo) time.Time {
	return time.Unix(0, stat.GetMtimeNs())
}

// verifyFile reports for every part of the file, in order, whether file
// holds it at the recorded offset, size being file's; a nil file holds
// none.
func (r *Restorer) verifyFile(ctx context.Context, file io.ReaderAt, size int64, reader *fileReader) ([]bool, error) {
	var matched []bool

	for _, err := range reader.runs(ctx, 0) {
		if err != nil {
			return nil, err
		}

		matched = append(matched, r.verifyParts(file, size, reader)...)
	}

	return matched, nil
}

// verifyParts is verifyFile for the parts of the run.
func (r *Restorer) verifyParts(file io.ReaderAt, size int64, reader *fileReader) []bool {
	matched := make([]bool, len(reader.parts))

	for i, part := range reader.parts {
		if file == nil || int64(part.Offset+part.Length) > size {
			continue
		}

		if part.Hole > 0 {
			matched[i] = zeroAt(file, int64(part.Offset), int64(part.Length))
			continue
		}

		buf := make([]byte, part.Length)

		_, err := file.ReadAt(buf, int64(part.Offset))
		if err != nil {
			continue
		}

		matched[i] = r.matches(reader, i, buf)
	}

	return matched
}

// verifyWritten rehashes every part of the assembled file, except the
// holes a salvage left.
func (r *Restorer) verifyWritten(ctx context.Context, file io.ReaderAt, reader *fileReader, missing spans) error {
	for parts, err := range reader.runs(ctx, 0) {
		if err != nil {
			return err
		}

		for i, part := range parts {
			if missing.holds(part) {
				continue
			}

			if part.Hole > 0 {
				if !zeroAt(file, int64(part.Offset), int64(part.Length)) {
					return errors.Errorf("hole at offset %d is not all zeros after writing", part.Offset)
				}

				continue
			}

			buf := make([]byte, part.Length)

			if _, err := file.ReadAt(buf, int64(part.Offset)); err != nil {
				return errors.Wrapf(err, "verifying the part at offset %d", part.Offset)
			}

			if !r.matches(reader, i, buf) {
				return errors.Errorf("part at offset %d does not hash to its ref after writing", part.Offset)
			}
		}
	}

	return nil
}

// matches reports whether chunk is the content of part i: its ref under
// the store key or in the clear must be the part's.
func (r *Restorer) matches(reader *fileReader, i int, chunk []byte) bool {
	part := reader.parts[i]
	if uint64(len(chunk)) != part.Length {
		return false
	}

	if part.Hole > 0 {
		return allZero(chunk)
	}

	if part.Ref == nil {
		return bytes.Equal(chunk, reader.inline)
	}

	if r.Key != nil && BlobRef(r.Key, chunk).Equal(part.Ref) {
		return true
	}

	return proto.NewObject(&proto.Blob{Data: chunk}).Ref().Equal(part.Ref)
}

// rechunked cuts the destination with the backup's chunker when it did not
// match at the recorded offsets, so parts that only moved are still found.
// It returns nil when there is nothing to gain or Rechunk is off.
func (r *Restorer) rechunked(path string, hasFile bool, matched []bool) *SeedMap {
	if !r.Rechunk || !hasFile || allTrue(matched) || !isLocalWrite(r.fs()) {
		return nil
	}

	local := NewSeedMap(r.Key, r.profile)
	if err := local.Add(path); err != nil {
		return nil
	}

	return local
}

// assemble writes every part of the run at its offset that dst does not
// already hold: matched parts are copied from source while they still hash
// to their refs, the rest come from the re-cut destination, the seeds, the
// files already restored, the cache or the store. A part another file of
// the restore is fetching is waited for and copied from that file once it
// lands. It returns the parts no source held, which is empty unless
// Salvage is set.
func (r *Restorer) assemble(ctx context.Context, dst target, source io.ReaderAt, reader *fileReader, matched, held []bool, local *SeedMap) ([]int, error) {
	var wanted []int

	for i, part := range reader.parts {
		offset := int64(part.Offset)

		if part.Hole > 0 {
			if !held[i] && !dst.empty {
				partial, _ := dst.WriterAt.(io.ReaderAt)
				if err := zeroRange(dst, partial, offset, int64(part.Length)); err != nil {
					return nil, err
				}
			}

			r.countSparse(ctx, int64(part.Length))

			continue
		}

		if part.Ref == nil {
			if err := r.put(dst, reader, i, reader.inline); err != nil {
				return nil, err
			}

			r.countBytes(ctx, &r.stats.BytesFromStore, "store", int64(len(reader.inline)))

			continue
		}

		if held[i] {
			r.record(dst, reader, i)
			r.countBytes(ctx, &r.stats.BytesFromDestination, "partial", int64(part.Length))

			continue
		}

		if matched != nil && matched[i] {
			buf := make([]byte, part.Length)
			if _, err := source.ReadAt(buf, offset); err == nil && r.matches(reader, i, buf) {
				if err := r.put(dst, reader, i, buf); err != nil {
					return nil, err
				}

				r.countBytes(ctx, &r.stats.BytesFromDestination, "destination", int64(part.Length))

				continue
			}
		}

		wanted = append(wanted, i)
	}

	copies := copiesOf(reader, wanted)

	for i, at := range copies {
		data, counter, source, ok := r.localCopy(reader, i, local)
		if !ok {
			continue
		}

		for _, j := range at {
			if err := r.put(dst, reader, j, data); err != nil {
				return nil, err
			}

			r.countBytes(ctx, counter, source, int64(len(data)))
		}

		delete(copies, i)
	}

	if dst.file == nil {
		return r.fetch(ctx, dst, reader, copies)
	}

	own, theirs, claims := r.claim(reader, copies)

	missing, err := r.fetch(ctx, dst, reader, own)

	// released before waiting, or two files each waiting for a part the
	// other could not read would wait forever
	for _, c := range claims {
		r.parts.release(c.hash, c.ch)
	}

	if err != nil || len(theirs) == 0 {
		return missing, err
	}

	again, err := r.await(ctx, dst, reader, theirs)
	if err != nil {
		return nil, err
	}

	more, err := r.fetch(ctx, dst, reader, again)
	if err != nil {
		return nil, err
	}

	missing = append(missing, more...)
	sort.Ints(missing)

	return missing, nil
}

// fetch writes every part in copies from the store, each once at all the
// offsets that hold it, and returns the parts a salvage goes without.
func (r *Restorer) fetch(ctx context.Context, dst target, reader *fileReader, copies map[int][]int) ([]int, error) {
	if len(copies) == 0 {
		return nil, nil
	}

	// a stream reports the file, not the part, so salvage asks for each
	// part on its own and learns exactly which ones are gone
	if parts, ok := r.Store.(PartReader); ok && !r.Salvage {
		return nil, r.stream(ctx, parts, dst, reader, copies)
	}

	if records, ok := r.Store.(RecordReader); ok {
		return r.readRecords(ctx, records, dst, reader, copies)
	}

	var (
		mu      sync.Mutex
		missing []int
	)

	grp, gctx := errgroup.WithContext(ctx)
	grp.SetLimit(dst.share(r.workers()))

	for i, at := range copies {
		grp.Go(func() error {
			lost, err := r.getPart(gctx, dst, reader, i, at, nil)
			if lost {
				mu.Lock()
				missing = append(missing, at...)
				mu.Unlock()
			}

			return err
		})
	}

	if err := grp.Wait(); err != nil {
		return nil, err
	}

	sort.Ints(missing)

	return missing, nil
}

type claimed struct {
	hash string
	ch   chan struct{}
}

// awaited is a part another fetch brings, wanted at every index in at.
type awaited struct {
	at []int
	ch chan struct{}
}

// claim splits copies into the parts this file fetches, claimed for it,
// and those another file of the restore already brings.
func (r *Restorer) claim(reader *fileReader, copies map[int][]int) (map[int][]int, map[int]awaited, []claimed) {
	own := make(map[int][]int, len(copies))
	theirs := map[int]awaited{}

	var claims []claimed

	for i, at := range copies {
		hash := string(reader.parts[i].Ref.Hash)

		ch, mine := r.parts.claim(hash)
		if !mine {
			theirs[i] = awaited{at: at, ch: ch}
			continue
		}

		own[i] = at
		claims = append(claims, claimed{hash: hash, ch: ch})
	}

	return own, theirs, claims
}

// await waits for each part another file brings and copies it from there,
// returning the parts it could not copy after all.
func (r *Restorer) await(ctx context.Context, dst target, reader *fileReader, theirs map[int]awaited) (map[int][]int, error) {
	again := map[int][]int{}

	for i, w := range theirs {
		select {
		case <-w.ch:
		case <-ctx.Done():
			return nil, ctx.Err()
		}

		data, counter, source, ok := r.localCopy(reader, i, nil)
		if !ok {
			again[i] = w.at
			continue
		}

		for _, j := range w.at {
			if err := r.put(dst, reader, j, data); err != nil {
				return nil, err
			}

			r.countBytes(ctx, counter, source, int64(len(data)))
		}
	}

	return again, nil
}

// getPart writes part i at every offset in at, from obj or, when that is
// nil, from the store; it reports a part a salvage goes without as lost.
func (r *Restorer) getPart(ctx context.Context, dst target, reader *fileReader, i int, at []int, obj *proto.Object) (bool, error) {
	part := reader.parts[i]

	if obj == nil {
		var err error
		if obj, err = reader.stored(ctx, i); err != nil {
			if r.Salvage && errors.Is(err, ErrNotFound) {
				return true, nil
			}

			return false, errors.Wrapf(err, "part %d (%x) of file %x", i, part.Ref.Hash, reader.fileRef())
		}
	}

	return false, r.writePart(ctx, dst, reader, at, obj)
}

// readRecords fetches the wanted parts through ReadRecords, neighbours
// together in batches of up to recordBatch bytes, as many batches at once
// as the restore's read budget allows; a part a batch did not return is
// read on its own.
func (r *Restorer) readRecords(ctx context.Context, records RecordReader, dst target, reader *fileReader, copies map[int][]int) ([]int, error) {
	leaders := make([]int, 0, len(copies))
	for i := range copies {
		leaders = append(leaders, i)
	}

	sort.Ints(leaders)

	budget, capacity := r.readBudget()

	var (
		mu      sync.Mutex
		missing []int
		stopped error
	)

	grp, gctx := errgroup.WithContext(ctx)

	for start := 0; start < len(leaders); {
		end, size := start+1, int64(reader.parts[leaders[start]].Length)
		for ; end < len(leaders) && end-start < MaxFilesPerRead; end++ {
			next := int64(reader.parts[leaders[end]].Length)
			if size+next > recordBatch {
				break
			}

			size += next
		}

		batch := leaders[start:end]
		start = end
		size = min(size, capacity)

		if stopped = budget.Acquire(gctx, size); stopped != nil {
			break
		}

		grp.Go(func() error {
			defer budget.Release(size)

			refs := make([]*proto.Ref, len(batch))
			for k, i := range batch {
				refs[k] = reader.parts[i].Ref
			}

			objects, err := records.ReadRecords(gctx, refs)
			if err != nil {
				return errors.Wrapf(err, "reading the parts of file %x", reader.fileRef())
			}

			parts, pctx := errgroup.WithContext(gctx)
			parts.SetLimit(r.workers())

			for k, i := range batch {
				parts.Go(func() error {
					lost, err := r.getPart(pctx, dst, reader, i, copies[i], objects[k])
					if lost {
						mu.Lock()
						missing = append(missing, copies[i]...)
						mu.Unlock()
					}

					return err
				})
			}

			return parts.Wait()
		})
	}

	if err := grp.Wait(); err != nil {
		return nil, err
	}

	if stopped != nil {
		return nil, stopped
	}

	sort.Ints(missing)

	return missing, nil
}

// localCopy returns part i from the re-cut destination, the seeds, the
// files already restored or the cache, whichever holds it first, with the counter and source it is
// counted under.
func (r *Restorer) localCopy(reader *fileReader, i int, local *SeedMap) ([]byte, *int64, string, bool) {
	part := reader.parts[i]

	if local != nil {
		if buf, _, ok := local.read(part); ok && r.matches(reader, i, buf) {
			return buf, &r.stats.BytesFromDestination, "destination", true
		}
	}

	if r.parts != nil {
		if buf, restored, ok := r.parts.read(part); ok {
			switch {
			case !r.matches(reader, i, buf):
				r.parts.forget(part)
			case restored:
				return buf, &r.stats.BytesFromRestored, "restored", true
			default:
				return buf, &r.stats.BytesFromSeeds, "seed", true
			}
		}
	}

	if r.Cache != nil {
		if obj, ok := r.Cache.Get(part.Ref); ok {
			data, err := reader.openPart(i, part, obj)
			if err == nil {
				return data, &r.stats.BytesFromCache, "cache", true
			}

			r.Cache.Drop(part.Ref)
		}
	}

	return nil, nil, "", false
}

// copiesOf groups the parts by ref under the first part holding it, so a
// file holding the same part several times fetches it once.
func copiesOf(reader *fileReader, indexes []int) map[int][]int {
	first := make(map[string]int, len(indexes))
	copies := make(map[int][]int, len(indexes))

	for _, i := range indexes {
		key := string(reader.parts[i].Ref.Hash)

		leader, ok := first[key]
		if !ok {
			first[key] = i
			leader = i
		}

		copies[leader] = append(copies[leader], i)
	}

	return copies
}

const (
	// stripeParts is how many parts a file needs per ReadParts call it
	// is read through, up to maxStripes calls: a server feeds one call
	// only so fast when it reads the parts itself.
	stripeParts = 256
	maxStripes  = 8
)

// stream fetches one copy of every wanted part of the run through
// ReadParts calls on its holder that each ask for a contiguous stripe of
// them, skipping every other part, so a server that can locate parts still
// finds them side by side.
func (r *Restorer) stream(ctx context.Context, parts PartReader, dst target, reader *fileReader, copies map[int][]int) error {
	ref := reader.holder

	leaders := make([]int, 0, len(copies))
	for i := range copies {
		leaders = append(leaders, i)
	}

	sort.Ints(leaders)

	n := min(dst.share(min(maxStripes, r.workers())), max(1, len(leaders)/stripeParts))
	stripe := make(map[int]int, len(leaders))

	for k, i := range leaders {
		stripe[i] = k * n / len(leaders)
	}

	var (
		mu   sync.Mutex
		seen = make(map[int]bool, len(copies))
	)

	grp, gctx := errgroup.WithContext(ctx)

	for j := range n {
		skip := make([]int, 0, len(reader.parts))
		for i := range reader.parts {
			if s, ok := stripe[i]; !ok || s != j {
				skip = append(skip, i)
			}
		}

		grp.Go(func() error {
			return parts.ReadParts(gctx, ref, skip, reader.within, func(i int, obj *proto.Object) error {
				if s, ok := stripe[i]; !ok || s != j {
					return errors.Errorf("file %x: unrequested part %d", ref.Hash, i)
				}

				mu.Lock()
				again := seen[i]
				seen[i] = true
				mu.Unlock()

				if again {
					return errors.Errorf("file %x: part %d streamed twice", ref.Hash, i)
				}

				return r.writePart(gctx, dst, reader, copies[i], obj)
			})
		})
	}

	if err := grp.Wait(); err != nil {
		return errors.Wrapf(err, "file %x", ref.Hash)
	}

	if len(seen) != len(copies) {
		return errors.Errorf("file %x: %d of %d parts streamed", ref.Hash, len(seen), len(copies))
	}

	return nil
}

// writePart opens a part's stored object, writes it at the offset of
// every part in at, which all hold it, and caches it.
func (r *Restorer) writePart(ctx context.Context, dst target, reader *fileReader, at []int, obj *proto.Object) error {
	part := reader.parts[at[0]]

	data, err := reader.openPart(at[0], part, obj)
	if err != nil {
		return err
	}

	for _, i := range at {
		if err := r.put(dst, reader, i, data); err != nil {
			return err
		}

		r.countBytes(ctx, &r.stats.BytesFromStore, "store", int64(len(data)))
	}

	if r.Cache != nil {
		_ = r.Cache.Put(part.Ref, obj)
	}

	return nil
}

// target is a file a restore assembles. When file is set, every part that
// lands in it is recorded, so the rest of the restore copies the part from
// there rather than fetch it again. A target that started out empty is
// left a hole where a part is all zeroes, which settle's truncate to the
// file's size reads back as zeroes.
type target struct {
	io.WriterAt
	file  *seedFile
	empty bool
	// runs is how many runs of the file assemble at once, sharing the
	// restore's workers
	runs int
}

// share is one run's part of n workers of the file.
func (dst target) share(n int) int {
	return max(1, n/max(1, dst.runs))
}

// recording reports whether the restore records where it writes parts:
// only on the local disk, where the map reads them back.
func (r *Restorer) recording() bool {
	return !r.DryRun && isLocalWrite(r.fs())
}

func (r *Restorer) target(w io.WriterAt, partial string, empty bool) target {
	if !r.recording() {
		return target{WriterAt: w, empty: empty}
	}

	return target{WriterAt: w, file: r.parts.restoring(partial), empty: empty}
}

// put writes data, the content of part i, at the part's offset.
func (r *Restorer) put(dst target, reader *fileReader, i int, data []byte) error {
	if dst.empty && allZero(data) {
		r.record(dst, reader, i)
		return nil
	}

	if _, err := dst.WriteAt(data, int64(reader.parts[i].Offset)); err != nil {
		return err
	}

	r.record(dst, reader, i)

	return nil
}

// record notes that dst holds part i.
func (r *Restorer) record(dst target, reader *fileReader, i int) {
	if part := reader.parts[i]; dst.file != nil && part.Ref != nil {
		r.parts.landed(string(part.Ref.Hash), dst.file, int64(part.Offset), int64(part.Length))
	}
}

// recordWhole records every part of the file ref names, which path holds
// whole.
func (r *Restorer) recordWhole(ctx context.Context, path string, reader *fileReader, ref *proto.Ref) error {
	if !r.recording() {
		return nil
	}

	dst := target{file: r.parts.restoring(path)}

	for parts, err := range reader.runs(ctx, 0) {
		if err != nil {
			return err
		}

		for i := range parts {
			r.record(dst, reader, i)
		}
	}

	r.parts.wrote(ref)

	return nil
}

// guess reads the seeds most likely to hold the parts of the file about to
// be restored at rel, as stat records it.
func (r *Restorer) guess(rel string, stat *proto.FileInfo) {
	if !r.DryRun {
		r.parts.guess(rel, stat)
	}
}

var zeroes = make([]byte, 64<<10)

func allZero(data []byte) bool {
	for len(data) > 0 {
		n := min(len(data), len(zeroes))
		if !bytes.Equal(data[:n], zeroes[:n]) {
			return false
		}

		data = data[n:]
	}

	return true
}
