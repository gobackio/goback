// Package pack stores objects in archives, each with an index of what it
// holds, in an ArchiveStorage such as a directory or a bucket. PackStorage
// is the store, built with NewPackStorage; it also compacts, garbage
// collects, scrubs and repairs its archives, and keeps each set's head.
package pack

// TODO: simplify the locking

import (
	"context"
	"fmt"
	"io"
	"io/fs"
	"log/slog"
	"sync"
	"sync/atomic"
	"time"

	"github.com/gobackio/goback/backup"
	"github.com/gobackio/goback/proto"
	"github.com/gobackio/goback/telemetry/laps"

	lru "github.com/hashicorp/golang-lru/v2"
	"github.com/pkg/errors"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/trace"
	"golang.org/x/sync/errgroup"
	"golang.org/x/sync/semaphore"
	pb "google.golang.org/protobuf/proto"
)

const (
	indexOpenerThreads = 10
	ArchiveSuffix      = ".goback"
	IndexExt           = ".idx"
	// CommittedExt marks an archive of a session that a commit made
	// committed, in stores written before the session's end marker said so.
	// The store still honours such a marker and deletes it with its archive,
	// but no longer writes one.
	CommittedExt  = ".committed"
	varIntMaxSize = 10
)

var (
	ErrFileNotFound = errors.New("requested file was not found")
	// ErrFileExists is CreateNew's answer for a name that is taken.
	ErrFileExists       = errors.New("the file exists")
	ErrInvalidExtension = errors.New("the provided extension is invalid")
)

// NewPackStorage builds a store from options; WithArchiveStorage and
// WithArchiveIndex are required.
func NewPackStorage(options ...PackOption) (*PackStorage, error) {
	opts := &packOptions{
		maxParallel: 1,
		maxSize:     1024 * 1024 * 1024,
		compaction: CompactionConfig{
			MinimumCandidates: 1000,
		},
	}

	for _, opt := range options {
		opt(opts)
	}

	if opts.logger == nil {
		opts.logger = slog.Default()
	}

	if opts.maxSize > MaxArchiveSize {
		return nil, fmt.Errorf("archives of %d bytes, at most %d", opts.maxSize, MaxArchiveSize)
	}

	if opts.storage == nil {
		return nil, errors.New("No archive storage provided")
	}

	if opts.indexCache != "" {
		opts.storage = &indexCache{ArchiveStorage: opts.storage, dir: opts.indexCache}
	}

	if opts.index == nil {
		return nil, errors.New("No archive index provided")
	}

	atRest := opts.atRestKey

	if opts.claimOpen <= 0 {
		opts.claimOpen = DefaultClaimOpen
	}

	if opts.claimGrace <= 0 {
		opts.claimGrace = DefaultClaimGrace
	}

	claims, _ := opts.index.(ClaimIndex)

	var bucket SessionMarkers = bucketMarkers{storage: opts.storage}
	markers := bucket
	if opts.markers != nil {
		markers = routedMarkers{bucket: bucket, other: opts.markers}
	}

	headTimes, err := lru.New[uint64, int64](headTimesKept)
	if err != nil {
		return nil, err
	}

	return &PackStorage{
		headTimes:        headTimes,
		markers:          markers,
		bucketMarkers:    bucket,
		claims:           claims,
		claimOpen:        opts.claimOpen,
		claimGrace:       opts.claimGrace,
		localSessions:    opts.localSessions,
		foreignRefs:      opts.foreignRefs,
		archives:         make([]*archive, 0),
		retired:          make(map[string]bool),
		sessions:         make(map[string]*writeSession),
		archiveSemaphore: semaphore.NewWeighted(int64(opts.maxParallel)),
		storage:          opts.storage,
		compaction:       opts.compaction,
		maxSize:          opts.maxSize,
		closeBeforeRead:  opts.closeBeforeRead,
		cache:            opts.cache,
		owned:            opts.owned,
		index:            opts.index,
		idleFinalize:     opts.idleFinalize,
		sessionLease:     opts.sessionLease,
		headsFor:         opts.headsFor,
		inBucket:         opts.inBucket,
		atRest:           atRest,
		observer:         opts.observer,
		logger:           opts.logger,
	}, nil
}

// PackStorage stores objects in archives. Writes made under a session
// (see BeginSession) go to that session's own archives and are visible only
// to the session until it stores a commit; writes without a session go to
// root archives and are visible at once.
type PackStorage struct {
	archiveSemaphore *semaphore.Weighted
	escrowMtx        sync.Mutex
	storage          ArchiveStorage
	compaction       CompactionConfig
	maxSize          uint64
	closeBeforeRead  bool
	cache            backup.ObjectStore
	owned            []io.Closer
	index            ArchiveIndex
	idleFinalize     time.Duration
	sessionLease     time.Duration
	headsFor         func(setID uint64) bool
	// headless are the sets whose head this process deleted
	headless sync.Map
	// markers holds every session's markers, bucketMarkers those the
	// storage keeps, which is all of them unless inBucket is set
	markers       SessionMarkers
	bucketMarkers SessionMarkers
	inBucket      func(ctx context.Context) bool

	// headMtx holds a set's head between reading and writing it, a set
	// taking the lock its id falls on
	headMtx [16]sync.Mutex
	// headTimes is when the commit a set's head names was received, for
	// the sets whose head this process read or wrote last
	headTimes *lru.Cache[uint64, int64]

	// sealSeen is the newest generation a listing of the seals found; a
	// session begins at it, which is never newer than the newest seal
	sealSeen atomic.Uint64

	// claims is the index again when it lets several processes write one
	// session, nil when this process is the only writer
	claims     ClaimIndex
	claimOpen  time.Duration
	claimGrace time.Duration
	// localSessions leaves a Put's index row for finalize to wait for
	localSessions bool
	// foreignRefs lets a commit reference what the store doesn't hold
	foreignRefs bool

	observer ArchiveObserver

	// all of these are guarded by mtx
	mtx      sync.RWMutex
	archives []*archive
	// retired names archives a rewrite replaced; they are never opened
	// again, whatever a stale index location says
	retired map[string]bool

	// retiredRead holds each retirement file the last listing found, as
	// read, by name
	retiredMtx  sync.Mutex
	retiredRead map[string]retirement

	// unforgotten names retired archives whose index rows are still to be
	// deleted, and forgotten those whose rows this process deleted
	forgetMtx   sync.Mutex
	unforgotten map[string]bool
	forgotten   map[string]bool

	sessionsMtx sync.Mutex
	sessions    map[string]*writeSession

	maintenanceMtx sync.Mutex
	lease          atomic.Pointer[maintenanceLease]
	atRest         *AtRestKey
	logger         *slog.Logger
}

type pendingObject struct {
	archive *archive
	record  *IndexRecord
}

var _ backup.ObjectStore = (*PackStorage)(nil)
var _ backup.Counter = (*PackStorage)(nil)
var _ backup.SessionStore = (*PackStorage)(nil)
var _ backup.Leased = (*PackStorage)(nil)

// SessionLease implements backup.Leased: zero when sessions never expire.
func (ps *PackStorage) SessionLease() time.Duration { return ps.sessionLease }

// Has reports whether the store holds a copy of the object that the caller
// may rely on. The newest record of the object decides: a tombstone newer
// than every copy makes it absent, unless an un-tombstone is newer still.
func (ps *PackStorage) Has(ctx context.Context, ref *proto.Ref) (bool, error) {
	has, err := ps.HasAll(ctx, []*proto.Ref{ref})
	if err != nil {
		return false, err
	}

	return has[0], nil
}

var _ backup.HasAller = (*PackStorage)(nil)

// HasAll implements backup.HasAller: Has for each of refs, from one lookup
// of their tombstones, one of their copies and one of the session's open
// archives.
func (ps *PackStorage) HasAll(ctx context.Context, refs []*proto.Ref) ([]bool, error) {
	has, err := ps.hasAll(ctx, refs)
	if err != nil {
		return nil, err
	}

	held := 0
	for _, h := range has {
		if h {
			held++
		}
	}

	caller := metric.WithAttributes(keyCaller.String(string(backup.LookupOf(ctx))))
	hasAsked.Add(ctx, int64(len(refs)), caller)
	hasHeld.Add(ctx, int64(held), caller)

	return has, nil
}

func (ps *PackStorage) hasAll(ctx context.Context, refs []*proto.Ref) ([]bool, error) {
	scope := ScopeOf(ctx)

	tombs := make([]*proto.Ref, 0, 2*len(refs))
	for _, ref := range refs {
		tomb := proto.TombstoneRef(ref)
		tombs = append(tombs, tomb, proto.TombstoneRef(tomb))
	}

	located, err := ps.index.LocateTombstones(tombs, scope)
	if err != nil {
		return nil, err
	}

	found, err := ps.index.LocateCopies(refs, scope)
	if err != nil {
		return nil, err
	}

	has := make([]bool, len(refs))
	var unheld []*proto.Ref

	for i, ref := range refs {
		tomb, untomb := tombs[2*i], tombs[2*i+1]

		has[i], err = ps.holds(scope, ref, located[string(tomb.Hash)], located[string(untomb.Hash)], found[string(ref.Hash)])
		if err != nil {
			return nil, err
		}

		if !has[i] {
			unheld = append(unheld, ref)
		}
	}

	// another process may hold them in an archive it has not finalized yet
	if ps.claims == nil || scope.Session == "" || len(unheld) == 0 {
		return has, nil
	}

	claimed, err := ps.claims.Holds(unheld, scope.Session)
	if err != nil {
		return nil, err
	}

	for i, ref := range refs {
		has[i] = has[i] || claimed[string(ref.Hash)]
	}

	return has, nil
}

// holds is Has for ref given the locations of its tombstones, its
// un-tombstones and its copies, short of the archives other processes have
// open.
func (ps *PackStorage) holds(scope Scope, ref *proto.Ref, tombs, untombs, copies []IndexLocation) (bool, error) {
	bound, err := ps.tombstoneBound(tombs, untombs)
	if err != nil {
		return false, err
	}

	for _, loc := range copies {
		a, err := ps.archiveByName(loc.Archive)
		if err != nil && !errors.Is(err, errArchiveRetired) {
			return false, err
		}

		if a == nil {
			continue
		}

		if bound == nil || a.newerThan(loc.Record, *bound) {
			return true, nil
		}
	}

	if ws := ps.lookupWriteSession(scope.Session); ws != nil {
		ws.pendingMtx.RLock()
		_, pending := ws.pending[string(ref.Hash)]
		ws.pendingMtx.RUnlock()

		if pending {
			return true, nil
		}
	}

	return false, nil
}

// tombstoneBound returns the version of the newest tombstone among tombs,
// or nil when there is none or an un-tombstone among untombs is newer.
func (ps *PackStorage) tombstoneBound(tombs, untombs []IndexLocation) (*Version, error) {
	tomb, err := ps.newest(tombs)
	if tomb == nil || err != nil {
		return nil, err
	}

	untomb, err := ps.newest(untombs)
	if err != nil {
		return nil, err
	}

	if untomb != nil && tomb.Before(*untomb) {
		return nil, nil
	}

	return tomb, nil
}

// newest returns the version of the newest of locs, nil for none.
func (ps *PackStorage) newest(locs []IndexLocation) (*Version, error) {
	var newest *Version

	for _, loc := range locs {
		a, err := ps.archiveByName(loc.Archive)
		if err != nil && !errors.Is(err, errArchiveRetired) {
			return nil, err
		}

		if a == nil {
			continue
		}

		if v := a.version(loc.Record); newest == nil || newest.Before(v) {
			newest = &v
		}
	}

	return newest, nil
}

// committedCopy finds a committed copy of ref the scope may read, passing
// over excluded archives, archives a rewrite retired and, when liveOnly,
// copies the last collection found unreachable. No copy is a nil archive.
func (ps *PackStorage) committedCopy(scope Scope, ref *proto.Ref, liveOnly bool, exclude ...string) (*archive, *IndexRecord, error) {
	for {
		loc, err := ps.index.LocateObject(ref, scope, exclude...)
		if errors.Is(err, ErrRecordNotFound) {
			return nil, nil, nil
		}

		if err != nil {
			return nil, nil, err
		}

		a, err := ps.archiveByName(loc.Archive)
		if err != nil && !errors.Is(err, errArchiveRetired) {
			return nil, nil, err
		}

		if a == nil || (liveOnly && a.candidate(ref.Hash)) {
			exclude = append(exclude, loc.Archive)
			continue
		}

		return a, &loc.Record, nil
	}
}

// committedCopies is committedCopy for each of refs from one lookup; a ref
// without such a copy has a nil archive.
func (ps *PackStorage) committedCopies(scope Scope, refs []*proto.Ref, liveOnly bool) ([]*archive, []*IndexRecord, error) {
	archives := make([]*archive, len(refs))
	records := make([]*IndexRecord, len(refs))

	if len(refs) == 0 {
		return archives, records, nil
	}

	found, err := ps.index.LocateCopies(refs, scope)
	if err != nil {
		return nil, nil, err
	}

	for i, ref := range refs {
		for _, loc := range found[string(ref.Hash)] {
			a, err := ps.archiveByName(loc.Archive)
			if err != nil && !errors.Is(err, errArchiveRetired) {
				return nil, nil, err
			}

			if a == nil || (liveOnly && a.candidate(ref.Hash)) {
				continue
			}

			archives[i], records[i] = a, &loc.Record

			break
		}
	}

	return archives, records, nil
}

func (ps *PackStorage) putWriteCache(ctx context.Context, obj *proto.Object, err error) error {
	if ps.cache != nil && err == nil && obj.Type().Metadata() {
		_ = ps.cache.Put(ctx, obj)
	}

	return err
}

func (ps *PackStorage) putReadCache(ctx context.Context) func(*proto.Object, error) (*proto.Object, error) {
	return func(obj *proto.Object, err error) (*proto.Object, error) {
		if ps.cache != nil && err == nil && obj.Type().Metadata() {
			_ = ps.cache.Put(ctx, obj)
		}

		return obj, err
	}
}

// forgetCached drops from the cache the objects of deleted archives that
// no other archive still holds.
func (ps *PackStorage) forgetCached(ctx context.Context, indexes []IndexFile) {
	if ps.cache == nil {
		return
	}

	seen := make(map[string]bool)
	var refs []*proto.Ref

	for _, idx := range indexes {
		for i := range idx {
			if key := string(idx[i].Sum[:]); proto.ObjectType(idx[i].Type).Metadata() && !seen[key] {
				seen[key] = true
				refs = append(refs, &proto.Ref{Hash: idx[i].Sum[:]})
			}
		}
	}

	grp, gctx := errgroup.WithContext(ctx)
	grp.SetLimit(fileWorkers)

	for start := 0; start < len(refs); start += lookupBatch {
		batch := refs[start:min(start+lookupBatch, len(refs))]

		grp.Go(func() error {
			copies, err := ps.index.LocateCopies(batch, Scope{})
			if err != nil {
				ps.logger.Warn("locating the objects of deleted archives failed", "err", err)
				return nil
			}

			for _, ref := range batch {
				if len(copies[string(ref.Hash)]) > 0 {
					continue
				}

				if err := ps.cache.Delete(gctx, ref); err != nil {
					ps.logger.Warn("dropping a deleted object from the metadata cache failed", "ref", fmt.Sprintf("%x", ref.Hash), "err", err)
				}
			}

			return nil
		})
	}

	_ = grp.Wait()
}

func (ps *PackStorage) getCache(ctx context.Context, ref *proto.Ref) *proto.Object {
	if ps.cache != nil {
		obj, err := ps.cache.Get(ctx, ref)
		if err == nil {
			return obj
		}
	}

	return nil
}

// Count implements backup.Counter.
func (ps *PackStorage) Count() (uint64, uint64, error) {
	return ps.index.CountObjects()
}

// Put implements backup.ObjectStore.
func (ps *PackStorage) Put(ctx context.Context, object *proto.Object) error {
	ctx, span := tracer.Start(ctx, "PackStorage.Put")
	defer span.End()

	if err := ps.lossMarked(ctx, object); err != nil {
		return err
	}

	return ps.putWriteCache(ctx, object, ps.put(ctx, object))
}

// lossMarked rewrites in place a commit that asks to be stored incomplete,
// so whoever indexes or answers for the commit after the put has the one
// stored.
func (ps *PackStorage) lossMarked(ctx context.Context, object *proto.Object) error {
	if object.Type() != proto.ObjectType_COMMIT || !object.GetCommit().GetIncomplete() {
		return nil
	}

	stored, err := ps.markLost(ctx, object)
	if err != nil {
		return err
	}

	pb.Reset(object)
	pb.Merge(object, stored)

	return nil
}

var _ backup.CommitBatcher = (*PackStorage)(nil)

// PutCommits implements backup.CommitBatcher: the commits' records go into
// the session's archive and the session commits once for them all, which
// points each set at the newest of its commits. A commit that names no
// parent and follows another commit of its set takes that one, as stored,
// as its parent.
func (ps *PackStorage) PutCommits(ctx context.Context, commits []*proto.Object) error {
	ctx, span := tracer.Start(ctx, "PackStorage.PutCommits")
	defer span.End()

	for _, object := range commits {
		if object.Type() != proto.ObjectType_COMMIT {
			return fmt.Errorf("PutCommits takes commits, not a %s", object.Type())
		}
	}

	if len(commits) == 0 {
		return nil
	}

	before := map[uint64]*proto.Object{}

	for _, object := range commits {
		commit := object.GetCommit()
		if prev := before[commit.GetSetId()]; prev != nil && commit.GetParent() == nil {
			commit.Parent, object.Stored = prev.Ref(), nil
		}

		if err := ps.lossMarked(ctx, object); err != nil {
			return err
		}

		if commit := object.GetCommit(); commit.GetSetId() != 0 {
			before[commit.GetSetId()] = object
		}
	}

	steps := laps.Start()

	var ws *writeSession

	for i, object := range commits {
		written, err := ps.write(ctx, object)
		if err != nil {
			// a later commit of the session must not take these records
			for _, done := range commits[:i] {
				ps.refuse(ctx, ws, done.Ref(), err)
			}

			return err
		}

		ws = written
	}

	steps.Lap("write")

	err := ps.commitSession(ctx, ws, commits, steps)
	for _, object := range commits {
		_ = ps.putWriteCache(ctx, object, err)
	}

	return err
}

func (ps *PackStorage) put(ctx context.Context, object *proto.Object) error {
	var steps *laps.Laps
	if object.Type() == proto.ObjectType_COMMIT {
		steps = laps.Start()
	}

	ws, err := ps.write(ctx, object)
	if err != nil {
		return err
	}

	if object.Type() != proto.ObjectType_COMMIT {
		return nil
	}

	steps.Lap("write")

	return ps.commitSession(ctx, ws, []*proto.Object{object}, steps)
}

// write stores object in its session's open archive and returns the
// session, which it returns with an error too once it found it. Once the
// row of a claimed archive is in, other processes may rely on the object.
func (ps *PackStorage) write(ctx context.Context, object *proto.Object) (*writeSession, error) {
	hdr, stored, err := proto.HeaderFor(object)
	if err != nil {
		return nil, err
	}

	return ps.writeRecord(ctx, hdr, stored)
}

// writeRecord is write for a record already encoded, filed under hdr.Ref.
func (ps *PackStorage) writeRecord(ctx context.Context, hdr *proto.ObjectHeader, stored []byte) (*writeSession, error) {
	ws, err := ps.writeSessionFor(ctx)
	if err != nil {
		return nil, err
	}

	var (
		claimed *archive
		indexed chan error
	)

	err = ps.withWritableArchive(ctx, ws, func(a *archive) error {
		err := a.putRaw(ctx, hdr, stored)
		if err != nil {
			return err
		}

		ws.addPending(a, hdr.Ref)

		// queued under the session lock, so a finalize that follows
		// finds the row queued and writes it first
		if a.rows != nil {
			if record := a.indexLocation(hdr.Ref); record != nil {
				claimed, indexed = a, a.rows.enqueue(*record)
			}
		}

		return nil
	})

	if err != nil {
		return ws, err
	}

	if claimed != nil {
		err := claimed.rows.wait(indexed)
		if lapsed(err) {
			// a commit elsewhere gave the archive up while this process
			// was still writing it
			_ = ps.finalizeArchive(claimed)

			return ws, fmt.Errorf("%w: %w", backup.ErrSessionLost, err)
		}

		if errors.Is(err, backup.ErrNoSession) {
			_ = ps.finalizeArchive(claimed)
			return ws, err
		}

		if err != nil {
			return ws, err
		}
	}

	ps.touchSession(ws)

	return ws, nil
}

// commitSession commits the session the commits' records were written in,
// refusing them all when it cannot, and points each set at the newest of
// them.
func (ps *PackStorage) commitSession(ctx context.Context, ws *writeSession, commits []*proto.Object, steps *laps.Laps) error {
	if err := ps.commit(ctx, ws, commits, steps); err != nil {
		for _, object := range commits {
			ps.refuse(ctx, ws, object.Ref(), err)
		}

		return err
	}

	// a commit is durable without its head; a restore without the index
	// then finds the set's previous one
	for _, object := range newestOfEachSet(commits) {
		if err := ps.AdvanceHead(object); err != nil {
			ps.logger.Warn("pointing the set at its new commit failed", "commit", fmt.Sprintf("%x", object.Ref().Hash), "err", err)
		}
	}

	steps.Lap("head")
	ps.logger.Info("committed session", append([]any{"session", ws.id, "commits", len(commits)}, steps.Attrs()...)...)

	return nil
}

// newestOfEachSet is, of each set the commits name, the one received last
// that may become its head, in the order the sets first appear.
func newestOfEachSet(commits []*proto.Object) []*proto.Object {
	newest := map[uint64]int{}

	var out []*proto.Object

	for _, object := range commits {
		commit := object.GetCommit()
		if commit.GetPartial() || commit.GetSetId() == 0 {
			continue
		}

		i, ok := newest[commit.GetSetId()]
		switch {
		case !ok:
			newest[commit.GetSetId()] = len(out)
			out = append(out, object)
		case commit.GetReceivedAtNs() > out[i].GetCommit().GetReceivedAtNs():
			out[i] = object
		}
	}

	return out
}

// ChecksAtCommit implements backup.CommitChecker.
func (ps *PackStorage) ChecksAtCommit() bool { return !ps.foreignRefs }

// refuse tombstones a commit that failed after its record was written, so
// the record stays dead even where a rebuild without the index would find
// it in an archive. While the session may still commit, the tombstone goes
// into the session, so the two are kept or dropped together, and a session
// it cannot be stored in is ended. Once the session committed, the record
// is kept, and the tombstone goes into a root archive.
func (ps *PackStorage) refuse(ctx context.Context, ws *writeSession, ref *proto.Ref, cause error) {
	// the request ending may be what refused the commit
	ctx = context.WithoutCancel(ctx)
	commit := fmt.Sprintf("%x", ref.GetHash())

	if ws.session != nil {
		outcome, ended, err := ps.sessionEnd(ws.id)
		if err != nil {
			ps.logger.Warn("reading how a refused commit's session ended failed", "commit", commit, "session", ws.id, "err", err)
		}

		ps.sessionsMtx.Lock()
		_, live := ps.sessions[ws.id]
		ps.sessionsMtx.Unlock()

		switch {
		case ended && outcome == SessionCommitted:
			ps.refuseCommitted(ctx, ref, cause)
			return
		case ended || !live:
			// the session took the record with its archives
			return
		}
	}

	err := ps.putTombstone(ctx, ws, ref, false)
	if err == nil {
		return
	}

	ps.logger.Warn("tombstoning a refused commit failed", "commit", commit, "cause", cause, "err", err)

	if ws.session == nil {
		return
	}

	if err := ps.endSession(ws.id); err != nil {
		ps.logger.Error("ending a session that holds a refused commit without its tombstone failed; a commit of the session keeps the record",
			"commit", commit, "session", ws.id, "err", err)
	}
}

// refuseCommitted tombstones a refused commit whose session committed in a
// root archive, finalized before it returns.
func (ps *PackStorage) refuseCommitted(ctx context.Context, ref *proto.Ref, cause error) {
	root, err := ps.writeSessionFor(context.Background())
	if err == nil {
		err = ps.putTombstone(ctx, root, ref, false)
	}

	if err == nil {
		err = ps.flushSession(root)
	}

	if err != nil {
		ps.logger.Error("tombstoning a refused commit its session committed failed; the record stays a commit",
			"commit", fmt.Sprintf("%x", ref.GetHash()), "cause", cause, "err", err)
	}
}

// commit makes everything the session wrote durable and visible under the
// commits whose records it holds: its open archive is finalized and its
// archives flip to committed. A session with an archive that failed to
// finalize cannot commit: the objects it acknowledged are in no index. A
// commit ends the session.
func (ps *PackStorage) commit(ctx context.Context, ws *writeSession, commits []*proto.Object, steps *laps.Laps) error {
	if err := ws.failed(); err != nil {
		return fmt.Errorf("session %s lost an archive: %w", ws.id, err)
	}

	// each commit's un-tombstone keeps everything the commit reaches; they
	// are stored with the session's last archive, before resurrect reads
	// the seals
	if ws.session != nil {
		for _, commit := range commits {
			if err := ps.putTombstone(ctx, ws, proto.TombstoneRef(commit.Ref()), false); err != nil {
				return fmt.Errorf("taking back the tombstones of what session %s relied on: %w", ws.id, err)
			}
		}
	}

	// an archive of ours that lapsed is lost now, which settle answers for
	err := ps.flushSession(ws)
	if err != nil && !lapsed(err) {
		return err
	}

	steps.Lap("flush")

	if ws.session == nil {
		return nil
	}

	if ps.claims != nil {
		if err := ps.settle(ws.id); err != nil {
			return err
		}

		steps.Lap("settle")
	}

	// a commit missing anything is refused, and the refusal's tombstone is
	// newer than its un-tombstone, so its session may store what is missing
	// and commit again
	skipped, whole, err := ps.checkCommits(ctx, ws, commits)
	if err != nil {
		return err
	}

	steps.Lap("check")

	if ps.claims != nil {
		for _, commit := range commits {
			if err := ps.kept(ctx, ws, commit.Ref()); err != nil {
				return err
			}
		}

		steps.Lap("kept")
	}

	if err := ps.resurrect(ctx, ws, skipped); err != nil {
		// what the session relied on is gone, so it can never commit; once
		// it has ended, marks no longer keep what its un-tombstones take back
		if errors.Is(err, backup.ErrSessionLost) {
			if endErr := ps.endSession(ws.id); endErr != nil {
				ps.logger.Warn("ending a session that lost objects failed", "session", ws.id, "err", endErr)
			}
		}

		return err
	}

	steps.Lap("resurrect")

	if commitAfterResurrect != nil {
		commitAfterResurrect()
	}

	outcome, err := ps.markEnded(ws.id, SessionCommitted)
	if err != nil {
		return err
	}

	if outcome != SessionCommitted {
		return fmt.Errorf("session %s ended before it committed: %w", ws.id, backup.ErrNoSession)
	}

	steps.Lap("ended")

	err = ps.index.CommitSession(ws.id)
	if err != nil {
		return err
	}

	steps.Lap("index")

	if x, ok := ps.index.(IncompleteIndex); ok && len(whole) > 0 {
		if err := x.ClearIncomplete(whole); err != nil {
			ps.logger.Warn("clearing what a commit found whole again failed", "session", ws.id, "err", err)
		}
	}

	ps.mtx.RLock()
	for _, a := range ps.archives {
		a.mtx.Lock()
		if a.session == ws.id {
			a.state = ArchiveCommitted
		}
		a.mtx.Unlock()
	}
	ps.mtx.RUnlock()

	err = ps.closeSession(ws.id, SessionCommitted)
	steps.Lap("close")

	return err
}

// releasePending drops the pending entries of an archive once the archive
// index can answer for them.
func (ps *PackStorage) releasePending(ws *writeSession, a *archive, index IndexFile) {
	ws.pendingMtx.Lock()
	for i := range index {
		key := string(index[i].Sum[:])
		if p, ok := ws.pending[key]; ok && p.archive == a {
			delete(ws.pending, key)
		}
	}
	ws.pendingMtx.Unlock()

	a.releaseWriteIndex()

	a.mtx.Lock()
	a.owner = nil
	a.mtx.Unlock()
}

// errArchiveRetired names an archive a rewrite replaced.
var errArchiveRetired = errors.New("archive was retired by a rewrite")

// archiveByName returns the loaded archive, opening it read-only from the
// storage if another writer finalized it.
func (ps *PackStorage) archiveByName(name string) (*archive, error) {
	ps.mtx.RLock()
	if ps.retired[name] {
		ps.mtx.RUnlock()
		return nil, errArchiveRetired
	}

	for _, archive := range ps.archives {
		if archive.name == name {
			ps.mtx.RUnlock()
			return archive, nil
		}
	}
	ps.mtx.RUnlock()

	return ps.openArchive(name, nil, nil)
}

// isRetired reports whether a rewrite replaced the archive.
func (ps *PackStorage) isRetired(name string) bool {
	ps.mtx.RLock()
	defer ps.mtx.RUnlock()

	return ps.retired[name]
}

// loadedNames names the archives the process has loaded and not retired.
func (ps *PackStorage) loadedNames() map[string]bool {
	ps.mtx.RLock()
	defer ps.mtx.RUnlock()

	names := make(map[string]bool, len(ps.archives))
	for _, a := range ps.archives {
		if !ps.retired[a.name] {
			names[a.name] = true
		}
	}

	return names
}

// retireArchive unloads an archive a rewrite replaced and keeps it from
// being opened again while its index rows and files go.
func (ps *PackStorage) retireArchive(a *archive) {
	ps.mtx.Lock()
	ps.retired[a.name] = true
	ps.mtx.Unlock()

	ps.unloadArchive(a)
}

// indexLocation returns the archive and record for the provided ref, or a nil
// record if the ref is not visible to the caller.
func (ps *PackStorage) indexLocation(ctx context.Context, ref *proto.Ref) (*archive, *IndexRecord, error) {
	scope := ScopeOf(ctx)

	a, rec, err := ps.committedCopy(scope, ref, false)
	if err != nil || a != nil {
		return a, rec, err
	}

	ws := ps.lookupWriteSession(scope.Session)
	if ws == nil {
		return nil, nil, nil
	}

	ws.pendingMtx.RLock()
	p, ok := ws.pending[string(ref.Hash)]
	ws.pendingMtx.RUnlock()

	if ok {
		return p.archive, p.record, nil
	}

	return nil, nil, nil
}

// Get implements backup.ObjectStore.
func (ps *PackStorage) Get(ctx context.Context, ref *proto.Ref) (*proto.Object, error) {
	ctx, span := tracer.Start(ctx, "PackStorage.Get")
	defer span.End()

	ps.touchSessionOf(ctx)

	obj, err := ps.get(ctx, ref)
	if err != nil && !errors.Is(err, backup.ErrNotFound) {
		// the copy may have moved while a rewrite retired its archive
		obj, err = ps.get(ctx, ref)
	}

	return ps.putReadCache(ctx)(obj, err)
}

func (ps *PackStorage) get(ctx context.Context, ref *proto.Ref) (*proto.Object, error) {
	archive, rec, err := ps.indexLocation(ctx, ref)
	if err != nil {
		return nil, err
	}

	if rec == nil {
		return nil, backup.ErrNotFound
	}

	// the cache answers only for what the index serves this caller, so
	// it never outlives a deletion or reaches past a scope
	if cached := ps.getCache(ctx, ref); cached != nil {
		return cached, nil
	}

	archive.mtx.RLock()
	needClose := !archive.readOnly && ps.closeBeforeRead
	archive.mtx.RUnlock()

	if needClose {
		trace.SpanFromContext(ctx).SetAttributes(attribute.Bool("close-before-read", true))
		ps.logger.Info("closing archive before reading an object", "archive", archive.name, "ref", fmt.Sprintf("%x", ref.Hash))
		err := ps.finalizeArchive(archive)

		if err != nil {
			return nil, err
		}
	}

	return archive.getRaw(ctx, ref, rec)
}

// Delete implements backup.ObjectStore.
func (ps *PackStorage) Delete(ctx context.Context, ref *proto.Ref) error {
	return ps.tombstone(ctx, ref, false)
}

// Erase implements backup.Eraser.
func (ps *PackStorage) Erase(ctx context.Context, ref *proto.Ref) error {
	return ps.tombstone(ctx, ref, true)
}

func (ps *PackStorage) tombstone(ctx context.Context, ref *proto.Ref, erase bool) error {
	ws, err := ps.writeSessionFor(ctx)
	if err != nil {
		return err
	}

	return ps.putTombstone(ctx, ws, ref, erase)
}

// putTombstone writes a tombstone of ref into the session's archive and,
// as put does for objects, waits for its row in a claimed archive.
func (ps *PackStorage) putTombstone(ctx context.Context, ws *writeSession, ref *proto.Ref, erase bool) error {
	var (
		claimed *archive
		indexed chan error
	)

	err := ps.withWritableArchive(ctx, ws, func(a *archive) error {
		if err := a.putTombstone(ctx, ref, erase); err != nil {
			return err
		}

		if a.rows != nil {
			if record := a.indexLocation(proto.TombstoneRef(ref)); record != nil {
				claimed, indexed = a, a.rows.enqueue(*record)
			}
		}

		return nil
	})
	if err != nil || claimed == nil {
		return err
	}

	err = claimed.rows.wait(indexed)
	if lapsed(err) {
		_ = ps.finalizeArchive(claimed)

		return fmt.Errorf("%w: %w", backup.ErrSessionLost, err)
	}

	if errors.Is(err, backup.ErrNoSession) {
		_ = ps.finalizeArchive(claimed)
	}

	return err
}

// stoppedWalk is an error a walk's callback or context returned, which
// ends the walk whatever archive it was in.
type stoppedWalk struct{ err error }

func (s stoppedWalk) Error() string { return s.err.Error() }
func (s stoppedWalk) Unwrap() error { return s.err }

// walkLoaded calls walk for each loaded archive that is not pending,
// holding no lock of the store while walk runs, so walk may call into it.
// An archive a rewrite retires during the walk and that then fails is
// passed over, and the archives loaded since are walked after, among them
// the rewrite's outputs.
func (ps *PackStorage) walkLoaded(walk func(*archive) error) error {
	seen := make(map[*archive]bool)

	for {
		var batch []*archive

		ps.mtx.RLock()
		for _, a := range ps.archives {
			if seen[a] {
				continue
			}

			seen[a] = true

			a.mtx.RLock()
			pending := a.state == ArchivePending
			a.mtx.RUnlock()

			if !pending {
				batch = append(batch, a)
			}
		}
		ps.mtx.RUnlock()

		var retired bool

		for _, a := range batch {
			err := walk(a)

			var stopped stoppedWalk
			if errors.As(err, &stopped) {
				return stopped.err
			}

			if err != nil && !ps.isRetired(a.name) {
				return err
			}

			retired = retired || err != nil
		}

		if !retired {
			return nil
		}
	}
}

// WalkHeaders implements backup.HeaderWalker over the committed archives.
func (ps *PackStorage) WalkHeaders(ctx context.Context, t proto.ObjectType, fn func(*proto.ObjectHeader) error) error {
	visit := func(hdr *proto.ObjectHeader, _ []byte, _, _ uint32) error {
		if err := ctx.Err(); err != nil {
			return stoppedWalk{err}
		}

		if t == proto.ObjectType_INVALID || hdr.Type == t {
			if err := fn(hdr); err != nil {
				return stoppedWalk{err}
			}
		}

		return nil
	}

	return ps.walkLoaded(func(archive *archive) error {
		if t != proto.ObjectType_INVALID {
			typed, err := archive.foreachOfType(ctx, t, false, visit)
			if err != nil || typed {
				return err
			}
		}

		return archive.foreach(loadNone, visit)
	})
}

// Walk implements backup.ObjectStore.
func (ps *PackStorage) Walk(ctx context.Context, load bool, t proto.ObjectType, fn backup.ObjectReceiver) error {
	return ps.walkLoaded(func(archive *archive) error {
		return ps.walkArchive(ctx, archive, load, t, fn)
	})
}

var _ backup.ArchiveWalker = (*PackStorage)(nil)

// WalkArchives implements backup.ArchiveWalker. An archive still open to
// writes is walked but not named.
func (ps *PackStorage) WalkArchives(ctx context.Context, t proto.ObjectType, skip func(string) bool, fn backup.ObjectReceiver) ([]string, error) {
	var names []string

	err := ps.walkLoaded(func(archive *archive) error {
		archive.mtx.RLock()
		final := archive.readOnly && archive.state == ArchiveCommitted
		archive.mtx.RUnlock()

		if final && skip(archive.name) {
			names = append(names, archive.name)
			return nil
		}

		if err := ctx.Err(); err != nil {
			return stoppedWalk{err}
		}

		if err := ps.walkArchive(ctx, archive, true, t, fn); err != nil {
			return err
		}

		if final {
			names = append(names, archive.name)
		}

		return nil
	})
	if err != nil {
		return nil, err
	}

	return names, nil
}

// walkArchive is Walk over one archive; an error fn returns comes back as
// a stoppedWalk.
func (ps *PackStorage) walkArchive(ctx context.Context, archive *archive, load bool, t proto.ObjectType, fn backup.ObjectReceiver) error {
	var pred loadPredicate

	switch {
	case !load:
		pred = loadNone
	case t == proto.ObjectType_INVALID:
		pred = loadAll
	default:
		pred = loadType(t)
	}

	visit := func(hdr *proto.ObjectHeader, bytes []byte, offset, length uint32) error {
		if t != proto.ObjectType_INVALID && hdr.Type != t {
			return nil
		}

		var obj *proto.Object

		if load {
			var err error

			obj, err = proto.ObjectFromStored(hdr, bytes)
			if err != nil {
				return errors.Wrapf(err, "object %x in archive %s", hdr.Ref.Hash, archive.name)
			}
		}

		if err := fn(obj); err != nil {
			return stoppedWalk{err}
		}

		return nil
	}

	if t != proto.ObjectType_INVALID {
		typed, err := archive.foreachOfType(ctx, t, load, visit)
		if err != nil || typed {
			return err
		}
	}

	ps.logger.Debug("reading archive", "archive", archive.name)

	return archive.foreach(pred, visit)
}

func (ps *PackStorage) unloadArchive(a *archive) {
	ps.mtx.Lock()
	filtered := make([]*archive, 0, len(ps.archives))
	for _, arch := range ps.archives {
		if arch.name != a.name {
			filtered = append(filtered, arch)
		}
	}
	ps.archives = filtered
	ps.mtx.Unlock()
}

// finalizeArchive closes the writer of a session's open archive and
// registers the archive with the index.
func (ps *PackStorage) finalizeArchive(a *archive) error {
	a.mtx.RLock()
	ws := a.owner
	a.mtx.RUnlock()

	if ws == nil {
		return nil
	}

	ws.mtx.Lock()
	defer ws.mtx.Unlock()

	if ws.archive != a {
		return nil
	}

	return ps.finalizeLocked(ws)
}

// finalizeLocked finalizes the session's open archive; the caller holds the
// session lock. The writer slot is released as soon as the writer is closed,
// even if storing or indexing its index fails. An archive the index refuses
// because its session is gone is deleted.
func (ps *PackStorage) finalizeLocked(ws *writeSession) error {
	a := ws.archive
	if a == nil {
		return nil
	}

	ws.archive = nil

	var rowsErr error

	if a.rows != nil {
		a.closing.Stop()

		if err := a.rows.drain(); err != nil && !lapsed(err) {
			rowsErr = err
		}
	}

	index, err := a.CloseWriter()
	ps.archiveSemaphore.Release(1)

	if index == nil {
		ws.fail(err)
		return err
	}

	// an archive missing rows of what it holds is not one to finalize
	if err == nil {
		err = rowsErr
	}

	if err == nil {
		var created time.Time

		created, err = a.indexCreated()
		a.setCreated(created)
	}

	if a.rows != nil {
		return ps.finalizeClaimed(ws, a, index, err)
	}

	info := ws.archiveInfo(a.name)
	info.Created = a.created

	indexErr := ps.index.IndexArchive(info, index)
	if errors.Is(indexErr, backup.ErrNoSession) {
		ps.dropArchive(a)
		return indexErr
	}

	if indexErr == nil {
		ps.releasePending(ws, a, index)
	}

	if err != nil {
		ws.fail(err)
		return err
	}

	ws.fail(indexErr)

	return indexErr
}

// finalizeClaimed turns a claimed archive pending, its objects being
// indexed already. One whose claim lapsed is turned lost and deleted: a
// commit may have stopped waiting for it, so its objects count as gone.
func (ps *PackStorage) finalizeClaimed(ws *writeSession, a *archive, index IndexFile, closeErr error) error {
	if closeErr != nil {
		ws.fail(closeErr)
		ps.abandon(ws, a)

		return closeErr
	}

	err := ps.claims.FinalizeArchive(a.name, ps.claimLimit(), a.created)
	if lapsed(err) {
		ps.logger.Warn("finalizing an archive after its claim lapsed; its objects are lost", "archive", a.name)
		ps.abandon(ws, a)

		return fmt.Errorf("archive %s: %w", a.name, err)
	}

	if errors.Is(err, backup.ErrNoSession) {
		ps.logger.Info("dropping an archive whose session ended while it was written", "archive", a.name)
		ps.forget(ws, a)

		return fmt.Errorf("archive %s: %w", a.name, err)
	}

	if err != nil {
		ws.fail(err)

		return err
	}

	ps.releasePending(ws, a, index)

	return nil
}

// abandon turns a claimed archive lost and deletes it.
func (ps *PackStorage) abandon(ws *writeSession, a *archive) {
	if _, err := ps.claims.Abandon(a.name, 0); err != nil {
		ps.logger.Warn("abandoning archive failed", "archive", a.name, "err", err)
	}

	ps.forget(ws, a)
}

// forget drops a claimed archive and what the session waits for from it.
func (ps *PackStorage) forget(ws *writeSession, a *archive) {
	ws.pendingMtx.Lock()
	for key, p := range ws.pending {
		if p.archive == a {
			delete(ws.pending, key)
		}
	}
	ws.pendingMtx.Unlock()

	ps.dropArchive(a)
}

// discardArchive closes a session's open archive without indexing it and
// deletes it; the caller holds the session lock.
func (ps *PackStorage) discardArchive(ws *writeSession) {
	a := ws.archive
	if a == nil {
		return
	}

	ws.archive = nil

	_, _ = a.CloseWriter()
	ps.archiveSemaphore.Release(1)
	ps.dropArchive(a)
}

// dropArchive unloads an archive and deletes its files.
func (ps *PackStorage) dropArchive(a *archive) {
	ps.unloadArchive(a)

	if err := a.Close(); err != nil {
		ps.logger.Warn("closing archive failed", "archive", a.name, "err", err)
	}

	ps.deleteArchiveFiles(a.name)
}

// hasIndexFile reports whether the archive's writer got as far as storing
// its index, which only a finalized archive has.
func (ps *PackStorage) hasIndexFile(name string) bool {
	return ps.stored(name + IndexExt)
}

// archiveStored tells the observer an archive is in the storage.
func (ps *PackStorage) archiveStored(a *archive, bytes int64) {
	if ps.observer != nil {
		ps.observer.ArchiveStored(a.name, bytes, a.session)
	}
}

// archivesDeleted tells the observer the archives are gone, in one call
// when it takes them together.
func (ps *PackStorage) archivesDeleted(names []string) {
	switch observer := ps.observer.(type) {
	case nil:
	case ArchiveBatchObserver:
		observer.ArchivesDeleted(names)
	default:
		for _, name := range names {
			observer.ArchiveDeleted(name)
		}
	}
}

// markedCommitted reports whether a commit marked the archive committed.
func (ps *PackStorage) markedCommitted(name string) bool {
	return ps.stored(name + CommittedExt)
}

// stored reports whether the storage holds the file.
func (ps *PackStorage) stored(name string) bool {
	_, err := Stat(ps.storage, name)

	return err == nil
}

// deleteArchiveFiles deletes an archive's files and reports whether its
// index and data are gone.
func (ps *PackStorage) deleteArchiveFiles(name string) bool {
	gone := true

	err := ps.storage.Delete(name + IndexExt)
	if err != nil && !notExist(err) {
		ps.logger.Warn("deleting index failed", "archive", name, "err", err)
		gone = false
	}

	err = ps.storage.Delete(name + ArchiveSuffix)
	if err != nil && !notExist(err) {
		ps.logger.Warn("deleting archive failed", "archive", name, "err", err)
		gone = false
	}

	if err == nil {
		ps.archivesDeleted([]string{name})
	}

	err = ps.storage.Delete(name + GCExt)
	if err != nil && !notExist(err) {
		ps.logger.Warn("deleting gc result failed", "archive", name, "err", err)
	}

	err = ps.storage.Delete(name + CommittedExt)
	if err != nil && !notExist(err) {
		ps.logger.Warn("deleting committed marker failed", "archive", name, "err", err)
	}

	return gone
}

// openArchive loads a finalized archive. One the index does not know is
// indexed as its session's markers have it: committed, pending while the
// session lives, or deleted once the session ended without committing.
// One it cannot place yet is left alone and not loaded. Its mark result
// is read as marks lists it, or asked for when marks is nil.
func (ps *PackStorage) openArchive(name string, listed *ListedFile, marks markListing) (*archive, error) {
	info, known, err := ps.index.LookupArchive(name)
	if err != nil {
		return nil, err
	}

	if !known {
		var place bool

		info, place, err = ps.placeUnknown(name)
		if err != nil || !place {
			return nil, err
		}
	}

	ps.mtx.RLock()
	retired := ps.retired[name]
	ps.mtx.RUnlock()

	if retired {
		return nil, errArchiveRetired
	}

	a, err := openArchive(ps.storage, name, listed, ps.atRest, ps.logger)
	if err != nil {
		return nil, err
	}

	a.gc, err = marks.read(ps.storage, name)
	if err != nil {
		ps.logger.Warn("ignoring unreadable gc result", "archive", name, "err", err)
	}

	if !known || info.Created.IsZero() {
		info.Created, err = ps.indexArchive(a, info, known)
		if err != nil {
			_ = a.Close()
			return nil, err
		}
	}

	a.state = info.State
	a.session = info.Session
	a.created = info.Created

	ps.mtx.Lock()
	defer ps.mtx.Unlock()

	for _, loaded := range ps.archives {
		if loaded.name == name {
			_ = a.Close()
			return loaded, nil
		}
	}

	ps.archives = append(ps.archives, a)

	return a, nil
}

// indexArchive indexes a loaded archive as info places it, with the time
// its index file was created, which it returns. An archive whose header is
// not goback's is refused before any of its records is indexed.
func (ps *PackStorage) indexArchive(a *archive, info ArchiveInfo, known bool) (time.Time, error) {
	if err := a.checkHeader(context.Background()); err != nil {
		return time.Time{}, err
	}

	created, err := a.indexCreated()
	if err != nil {
		return time.Time{}, fmt.Errorf("reading when the index of %s was created: %w", a.name, err)
	}

	idx, err := a.getIndex()
	if err != nil {
		return time.Time{}, err
	}

	if !known {
		ps.logger.Info("indexing archive", "archive", a.name, "state", info.State)
	}

	info.Created = created

	// an archive the index knows without its creation time gets it
	return created, ps.index.IndexArchive(info, idx)
}

// withWritableArchive runs writer against the session's open archive,
// opening one when the session has none or its archive is full. Writes of
// one session are serialized.
func (ps *PackStorage) withWritableArchive(ctx context.Context, ws *writeSession, writer func(*archive) error) error {
	ws.mtx.Lock()
	defer ws.mtx.Unlock()

	if ws.archive != nil {
		ws.archive.mtx.RLock()
		full := ws.archive.size >= ps.maxSize
		ws.archive.mtx.RUnlock()

		// the timer finalizes an archive that has been open for as long
		// as it may be, unless the process had no CPU to run it
		expired := ws.archive.rows != nil && time.Since(ws.archive.opened) >= ps.claimOpen

		if full || expired {
			ps.logger.Debug("finalizing archive", "archive", ws.archive.name, "full", full)
			err := ps.finalizeLocked(ws)
			if err != nil && !lapsed(err) {
				return err
			}
		}
	}

	if ws.archive == nil {
		err := ps.archiveSemaphore.Acquire(ctx, 1)
		if err != nil {
			return err
		}

		a, err := newArchive(ps.storage, ws.placement.Dir(), ps.atRest, ps.logger)
		if err != nil {
			ps.archiveSemaphore.Release(1)
			return err
		}

		a.owner = ws
		a.session = ws.id
		a.state = ws.state()
		a.stored = ps.archiveStored

		if ps.claims != nil && ws.session != nil {
			if err := ps.claim(a); err != nil {
				_ = a.Close()
				ps.archiveSemaphore.Release(1)
				ps.deleteArchiveFiles(a.name)

				return err
			}
		}

		ps.mtx.Lock()
		ps.archives = append(ps.archives, a)
		ps.mtx.Unlock()

		ws.archive = a
	}

	ws.lastWrite = time.Now()

	return writer(ws.archive)
}

// Close implements backup.ObjectStore.
func (ps *PackStorage) Close() error {
	err := ps.Flush()
	if err != nil {
		return err
	}

	ps.mtx.Lock()
	defer ps.mtx.Unlock()

	for i := range ps.archives {
		err := ps.archives[i].Close()
		if err != nil {
			return err
		}
	}

	if ps.cache != nil {
		if cls, ok := ps.cache.(io.Closer); ok {
			cls.Close()
		}
	}

	for _, owned := range ps.owned {
		if err := owned.Close(); err != nil {
			return err
		}
	}

	return nil
}

// Open implements backup.ObjectStore. It logs how long each step took.
func (ps *PackStorage) Open() error {
	steps := laps.Start()

	names, listed, retired, err := ps.archiveListing()
	if err != nil {
		return errors.Wrap(err, "failed listing archive names")
	}

	steps.Lap("list")

	// a process that retired these may have stopped before their rows went
	if err := ps.forgetRetired(retired); err != nil {
		ps.logger.Warn("removing the index rows of retired archives failed", "archives", len(retired), "err", err)
	}

	steps.Lap("retired")

	// sessions first: an archive of a live session is indexed pending under it
	if err := ps.reconcileSessions(listed); err != nil {
		return err
	}

	steps.Lap("sessions")

	marks, err := listMarks(ps.storage)
	if err != nil {
		return errors.Wrap(err, "failed listing gc results")
	}

	steps.Lap("marks")

	if _, err := ps.sealGenerations(); err != nil {
		return errors.Wrap(err, "failed listing seals")
	}

	steps.Lap("seals")

	sem := semaphore.NewWeighted(indexOpenerThreads)
	group, ctx := errgroup.WithContext(context.Background())

	for _, name := range names {
		if err = sem.Acquire(ctx, 1); err != nil {
			break
		}

		group.Go(func() error {
			defer sem.Release(1)

			_, err := ps.openArchive(name, listed[name], marks)

			return err
		})
	}

	if err := group.Wait(); err != nil {
		return err
	}

	steps.Lap("archives")
	ps.logger.Info("opened archives", append([]any{"archives", len(names), "marks", len(marks)}, steps.Attrs()...)...)

	return nil
}

// refreshArchives catches the loaded archives up with the storage and the
// index: it opens the archives other processes stored since, takes up the
// commits of archives it loaded while they were pending, and unloads the
// committed archives whose files are gone.
func (ps *PackStorage) refreshArchives() error {
	ps.mtx.RLock()
	loaded := make(map[string]*archive, len(ps.archives))
	for _, a := range ps.archives {
		loaded[a.name] = a
	}
	ps.mtx.RUnlock()

	// settled before the listing, an archive this process wrote was stored
	// before it, so one the listing lacks is gone
	settled := make(map[string]ArchiveState)
	for name, a := range loaded {
		a.mtx.RLock()
		if a.readOnly && a.owner == nil {
			settled[name] = a.state
		}
		a.mtx.RUnlock()
	}

	names, files, retired, err := ps.archiveListing()
	if err != nil {
		return errors.Wrap(err, "failed listing archive names")
	}

	// a rewrite must not take the rows a process that retired an archive
	// left behind for a copy
	if err := ps.forgetRetired(retired); err != nil {
		return errors.Wrap(err, "removing the index rows of retired archives")
	}

	listed := make(map[string]bool, len(names))
	for _, name := range names {
		listed[name] = true
	}

	sem := semaphore.NewWeighted(indexOpenerThreads)
	group, ctx := errgroup.WithContext(context.Background())

	for name := range listed {
		if loaded[name] != nil {
			continue
		}

		if err := sem.Acquire(ctx, 1); err != nil {
			break
		}

		group.Go(func() error {
			defer sem.Release(1)

			// an archive another process is still writing is that
			// process's to finish or clean up
			info, known, err := ps.index.LookupArchive(name)
			if err != nil {
				return err
			}

			if (known && info.State == ArchiveOpen) || (!known && !ps.hasIndexFile(name)) {
				return nil
			}

			_, err = ps.openArchive(name, files[name], nil)
			if errors.Is(err, errArchiveRetired) {
				return nil
			}

			return err
		})
	}

	if err := group.Wait(); err != nil {
		return err
	}

	for name, state := range settled {
		a := loaded[name]

		if state == ArchiveCommitted {
			if !listed[name] {
				ps.unloadArchive(a)
				_ = a.Close()
			}

			continue
		}

		info, known, err := ps.index.LookupArchive(name)
		if err != nil {
			return err
		}

		if known && info.State == ArchiveCommitted {
			a.mtx.Lock()
			a.state, a.session = ArchiveCommitted, ""
			a.mtx.Unlock()
		}
	}

	return nil
}

// File is one archive, index or gc file held by an ArchiveStorage.
type File interface {
	io.Reader
	io.Writer
	io.Seeker
	io.Closer

	Stat() (fs.FileInfo, error)
}

// ReaderAtContext is a File that reads at an offset on behalf of ctx; the
// store reads archives through it in place of io.ReaderAt where a File
// has it.
type ReaderAtContext interface {
	ReadAtContext(ctx context.Context, buf []byte, offset int64) (int, error)
}

// ArchiveStorage holds a store's files under slash-separated names; Open of
// a missing name is ErrFileNotFound.
type ArchiveStorage interface {
	Create(name string) (File, error)
	// CreateNew stores data under name unless a file has it already, which
	// it answers with ErrFileExists; of several callers racing for a name,
	// exactly one succeeds.
	CreateNew(name string, data []byte) error
	Open(name string) (File, error)
	List(extension string) ([]string, error)
	Delete(name string) error
	// Move stores the file under to in place of from, replacing what to
	// held; a missing from is ErrFileNotFound.
	Move(from, to string) error
	DeleteAll() error
}

// Syncer is an ArchiveStorage whose writes are durable only once synced,
// as a directory's are. Sync makes the named file and its name durable.
type Syncer interface {
	Sync(name string) error
}

// ListedFile is a file a listing found, with its size and when it was stored.
type ListedFile struct {
	Name     string
	Size     int64
	Modified time.Time
}

// InfoLister is implemented by an ArchiveStorage that lists its files with
// their sizes and modification times, as List names them, in one listing.
type InfoLister interface {
	ListInfo(extension string) ([]ListedFile, error)
}

// ListedOpener is implemented by an ArchiveStorage that opens a file a
// listing found from what the listing said of it, without asking the
// storage again.
type ListedOpener interface {
	OpenListed(file ListedFile) (File, error)
}

// OpenListed opens a listed file through the storage's ListedOpener when
// it is one and Open otherwise; a wrapping ArchiveStorage implements
// ListedOpener with it.
func OpenListed(storage ArchiveStorage, file ListedFile) (File, error) {
	if opener, ok := storage.(ListedOpener); ok {
		return opener.OpenListed(file)
	}

	return storage.Open(file.Name)
}

// Stater is implemented by an ArchiveStorage whose Open starts reading the
// file, so asking only for its size and modification time costs less
// through Stat, which also has the time as exactly as the storage keeps it.
type Stater interface {
	Stat(name string) (fs.FileInfo, error)
}

// Stat says how big the named file is and when it was stored, through the
// storage's Stater when it is one and by opening the file otherwise; a
// missing file is ErrFileNotFound. A wrapping ArchiveStorage implements
// Stater with it.
func Stat(storage ArchiveStorage, name string) (fs.FileInfo, error) {
	if stater, ok := storage.(Stater); ok {
		return stater.Stat(name)
	}

	file, err := storage.Open(name)
	if err != nil {
		return nil, err
	}
	defer file.Close()

	return file.Stat()
}

// ListInfo lists the storage's files with their sizes and modification
// times, through its InfoLister when it is one and by opening each file
// otherwise; a wrapping ArchiveStorage implements InfoLister with it.
func ListInfo(storage ArchiveStorage, extension string) ([]ListedFile, error) {
	if lister, ok := storage.(InfoLister); ok {
		return lister.ListInfo(extension)
	}

	names, err := storage.List(extension)
	if err != nil {
		return nil, err
	}

	files := make([]ListedFile, len(names))
	found := make([]bool, len(names))

	grp := new(errgroup.Group)
	grp.SetLimit(fileWorkers)

	for i, name := range names {
		grp.Go(func() error {
			file, err := storage.Open(name)
			if notExist(err) {
				return nil
			}

			if err != nil {
				return err
			}
			defer file.Close()

			info, err := file.Stat()
			if err != nil {
				return err
			}

			files[i], found[i] = ListedFile{Name: name, Size: info.Size(), Modified: info.ModTime()}, true

			return nil
		})
	}

	if err := grp.Wait(); err != nil {
		return nil, err
	}

	listed := files[:0]
	for i, file := range files {
		if found[i] {
			listed = append(listed, file)
		}
	}

	return listed, nil
}

// IndexLocation is where an ArchiveIndex found an object.
type IndexLocation struct {
	Archive string
	Record  IndexRecord
	// Incomplete is set on a copy that reaches content a commit marked
	// lost.
	Incomplete bool
}

// IncompleteIndex is implemented by an index that flags the copies of
// objects that reach content a commit marked lost, which a commit check
// walks into instead of taking them as whole.
type IncompleteIndex interface {
	// MarkIncomplete flags the copies of refs in the session's archives.
	MarkIncomplete(session string, refs []*proto.Ref) error
	// ClearIncomplete clears the flag from every copy of refs.
	ClearIncomplete(refs []*proto.Ref) error
}

var (
	// ErrRecordNotFound is LocateObject's answer when no visible archive holds the object.
	ErrRecordNotFound = errors.New("couldn't find index record")
)

// ArchiveIndex maps refs to the archives holding them, records each
// archive's visibility, and keeps the live sessions.
type ArchiveIndex interface {
	SessionIndex

	LocateObject(ref *proto.Ref, scope Scope, exclude ...string) (IndexLocation, error)
	// LocateCopies returns every copy the archives visible to scope hold
	// of each ref, keyed by its hash; a ref none holds is absent.
	LocateCopies(refs []*proto.Ref, scope Scope) (map[string][]IndexLocation, error)
	// LocateTombstones is LocateCopies for refs of tombstones and
	// un-tombstones: it finds tombstone records only.
	LocateTombstones(refs []*proto.Ref, scope Scope) (map[string][]IndexLocation, error)
	LookupArchive(archive string) (ArchiveInfo, bool, error)
	// IndexArchive registers an archive; a pending one needs a live session.
	// Of an archive it already knows, it only records a creation time the
	// index lacks.
	IndexArchive(archive ArchiveInfo, index IndexFile) error
	// DeleteArchives forgets the archives and their objects, all or none.
	DeleteArchives(names []string) error
	Close() error
	CountObjects() (uint64, uint64, error)
}
