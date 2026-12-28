package backup

import (
	"context"
	"fmt"
	"hash/fnv"
	"io"
	"math"
	"slices"
	"sort"
	"sync"
	"sync/atomic"

	"github.com/gobackio/goback/backup/blobcache"
	"github.com/gobackio/goback/backup/chunker"
	"github.com/gobackio/goback/backup/presence"
	"github.com/gobackio/goback/backup/storekey"
	"github.com/gobackio/goback/proto"

	"github.com/pkg/errors"
	"go4.org/syncutil"
	"golang.org/x/sync/semaphore"
)

const (
	// SplitFileSize is the smallest content size whose file object may be
	// split into sub-file objects.
	SplitFileSize = 4096 * chunker.SmallestChunk

	// inFlightBytes bounds the chunk bytes one file uploads at once
	inFlightBytes = 20 << 20

	// readWindow bounds the parts a streaming read holds in memory, and
	// readWindowBytes their bytes, letting at least one through
	readWindow      = 32
	readWindowBytes = 8 << 20
)

// newFileWriter cuts a file of the given size into blobs with profile. With
// a key the blobs and any inline content are sealed under it.
func newFileWriter(ctx context.Context, store ObjectStore, key *storekey.Key, profile chunker.Profile, size int64) *fileWriter {
	return &fileWriter{
		store:            store,
		key:              key,
		size:             size,
		chunker:          chunker.FastCDC{Profile: profile},
		parts:            make([]*proto.FilePart, 0),
		assumed:          make(map[string]*proto.FilePart),
		storageErr:       new(atomic.Pointer[error]),
		storageSemaphore: semaphore.NewWeighted(inFlightBytes),
		ctx:              ctx,
	}
}

// PutFile stores size bytes of content as a file, cut with profile and
// sealed under key as a backup would, and returns the ref a tree node
// should carry.
func PutFile(ctx context.Context, store ObjectStore, key *storekey.Key, profile chunker.Profile, size int64, content io.Reader) (*proto.Ref, error) {
	writer := newFileWriter(ctx, store, key, profile, size)

	if _, err := io.Copy(writer, content); err != nil {
		return nil, err
	}

	if err := writer.Close(); err != nil {
		return nil, err
	}

	return writer.Ref(), nil
}

type fileWriter struct {
	store            ObjectStore
	key              *storekey.Key
	size             int64
	buf              []byte
	blobSize         int
	offset           int64
	chunker          chunker.FastCDC
	parts            []*proto.FilePart
	storageErr       *atomic.Pointer[error]
	storageGroup     syncutil.Group
	storageSemaphore *semaphore.Weighted
	ref              *proto.Ref
	ctx              context.Context

	// known holds blob refs the previous version of the file had, which
	// are not uploaded
	known map[string]struct{}

	// sent holds the refs uploaded so far in this run, shared across files
	sent *sentSet

	// filters say which refs the store probably holds; only consulted when
	// a confirmer can check the assumption
	filters   presence.Set
	confirmer Confirmer

	// forced refs are uploaded whatever known and the filters say
	forced map[string]struct{}

	// checker, set for content that cannot be read again, asks the store
	// about filter hits before they are dropped instead of assuming them
	checker refChecker
	held    []heldChunk
	heldLen int

	// assumed are the parts skipped on the strength of known or a filter,
	// by ref, until the confirmer answers for them
	assumed  map[string]*proto.FilePart
	window   *chunkWindow
	source   io.ReaderAt
	repaired int

	// waits are uploads other files of the run own that this file's parts
	// depend on
	waits []*sentEntry

	// cache, when set, receives every blob this file uploads
	cache *blobcache.Cache

	// uploaded, when set, counts the chunk bytes this file sends
	uploaded *int64

	// blobs, when set, puts the blobs in place of store
	blobs *blobBatcher

	pending int32
}

// fileChangedError reports parts whose content on disk no longer hashes
// to the ref the store lacks, so the file has to be read again.
type fileChangedError struct {
	refs []*proto.Ref
}

func (e *fileChangedError) Error() string {
	return fmt.Sprintf("%d parts changed on disk before the store confirmed them", len(e.refs))
}

// sentSet remembers the refs one backup run uploads, so a chunk that
// appears in several files goes up once: the first writer claims it and
// the others wait for that upload.
type sentSet struct {
	mtx  sync.Mutex
	refs map[string]*sentEntry
}

type sentEntry struct {
	done chan struct{}
	err  error
}

func newSentSet() *sentSet {
	return &sentSet{refs: make(map[string]*sentEntry)}
}

// claim reports whether the caller has to upload the ref; when not, the
// entry says when the upload that was claimed earlier has finished.
func (s *sentSet) claim(ref *proto.Ref) (*sentEntry, bool) {
	if s == nil {
		return nil, true
	}

	s.mtx.Lock()
	defer s.mtx.Unlock()

	if entry, ok := s.refs[string(ref.Hash)]; ok {
		return entry, false
	}

	s.refs[string(ref.Hash)] = &sentEntry{done: make(chan struct{})}

	return nil, true
}

// finish records the outcome of a claimed upload.
func (s *sentSet) finish(ref *proto.Ref, err error) {
	if s == nil {
		return
	}

	s.mtx.Lock()
	entry := s.refs[string(ref.Hash)]
	if err != nil {
		delete(s.refs, string(ref.Hash))
	}
	s.mtx.Unlock()

	if entry != nil {
		entry.err = err
		close(entry.done)
	}
}

func (e *sentEntry) wait() error {
	<-e.done

	return e.err
}

// split emits buf[:length] as a blob and uploads it in the background.
func (bfw *fileWriter) split(length int) {
	chunkBytes := make([]byte, length)
	copy(chunkBytes, bfw.buf[:length])

	blob, ref := bfw.seal(chunkBytes)

	part := &proto.FilePart{
		Ref:    ref,
		Offset: uint64(bfw.offset),
		Length: uint64(length),
	}

	bfw.parts = append(bfw.parts, part)
	bfw.offset += int64(length)

	key := string(ref.Hash)
	if _, forced := bfw.forced[key]; !forced {
		_, known := bfw.known[key]
		if known || (bfw.confirmer != nil && bfw.filters.Test(ref.Hash)) {
			if !known && bfw.checker != nil {
				bfw.hold(heldChunk{ref: ref, blob: blob, part: part})
				return
			}

			if bfw.confirmer != nil {
				bfw.assumed[key] = part
				bfw.window.put(key, blob, length)
			}

			return
		}
	}

	bfw.upload(ref, blob, length)
}

// Filter hits a checker answers for are held until heldChunks of them or
// heldBytes of content wait.
const (
	heldChunks = 256
	heldBytes  = 32 << 20
)

type refChecker interface {
	Missing(ctx context.Context, refs []*proto.Ref) ([]*proto.Ref, error)
}

type heldChunk struct {
	ref  *proto.Ref
	blob *proto.Object
	part *proto.FilePart
}

func (bfw *fileWriter) hold(chunk heldChunk) {
	bfw.held = append(bfw.held, chunk)
	bfw.heldLen += int(chunk.part.Length)

	if len(bfw.held) >= heldChunks || bfw.heldLen >= heldBytes {
		bfw.check()
	}
}

// check asks the store which held chunks it lacks, uploads those and
// assumes the rest.
func (bfw *fileWriter) check() {
	if len(bfw.held) == 0 {
		return
	}

	held := bfw.held
	bfw.held, bfw.heldLen = nil, 0

	refs := make([]*proto.Ref, len(held))
	for i, chunk := range held {
		refs[i] = chunk.ref
	}

	missing, err := bfw.checker.Missing(bfw.ctx, refs)
	if err != nil {
		bfw.storageErr.CompareAndSwap(nil, &err)
		return
	}

	lacks := make(map[string]bool, len(missing))
	for _, ref := range missing {
		lacks[string(ref.Hash)] = true
	}

	for _, chunk := range held {
		if lacks[string(chunk.ref.Hash)] {
			bfw.upload(chunk.ref, chunk.blob, int(chunk.part.Length))
		} else {
			bfw.assumed[string(chunk.ref.Hash)] = chunk.part
		}
	}
}

// hole records the next n bytes of the file as a run of zeros it left
// unallocated: a hole part, which ends the chunk before it. Parts count a
// hole's length in Length as well, as every reader of them does.
func (bfw *fileWriter) hole(n int64) {
	if n <= 0 {
		return
	}

	if bfw.blobSize > 0 {
		bfw.split(bfw.blobSize)
		bfw.blobSize = 0
	}

	bfw.chunker.Reset()

	if last := len(bfw.parts) - 1; last >= 0 && bfw.parts[last].Hole > 0 {
		bfw.parts[last].Length += uint64(n)
		bfw.parts[last].Hole += uint64(n)
	} else {
		bfw.parts = append(bfw.parts, &proto.FilePart{Offset: uint64(bfw.offset), Length: uint64(n), Hole: uint64(n)})
	}

	bfw.offset += n
}

// seal turns a chunk into the blob object that is stored for it, plain or
// sealed under the store key, and returns its ref.
func (bfw *fileWriter) seal(chunk []byte) (*proto.Object, *proto.Ref) {
	if bfw.key == nil {
		blob := proto.NewObject(&proto.Blob{Data: chunk})
		return blob, blob.Ref()
	}

	sealed := SealBlob(bfw.key, chunk)

	return proto.NewObject(sealed), sealed.SealedRef()
}

// upload stores a blob in the background unless another file of the run
// is already uploading it, in which case that upload is awaited at Close.
func (bfw *fileWriter) upload(ref *proto.Ref, blob *proto.Object, length int) {
	entry, mine := bfw.sent.claim(ref)
	if !mine {
		bfw.waits = append(bfw.waits, entry)
		return
	}

	if err := bfw.storageSemaphore.Acquire(bfw.ctx, int64(length)); err != nil {
		bfw.sent.finish(ref, err)
		bfw.storageErr.CompareAndSwap(nil, &err)

		return
	}

	atomic.AddInt32(&bfw.pending, 1)

	bfw.storageGroup.Go(func() error {
		defer bfw.storageSemaphore.Release(int64(length))
		defer atomic.AddInt32(&bfw.pending, -1)

		var err error
		if bfw.blobs != nil {
			err = bfw.blobs.put(bfw.ctx, blob)
		} else {
			err = bfw.store.Put(bfw.ctx, blob)
		}

		bfw.sent.finish(ref, err)

		if err == nil && bfw.uploaded != nil {
			atomic.AddInt64(bfw.uploaded, int64(length))
		}

		if err == nil && bfw.cache != nil {
			_ = bfw.cache.Put(ref, blob)
		}

		if err != nil {
			// store the error here so future calls to write can exit early
			bfw.storageErr.CompareAndSwap(nil, &err)
		}
		return err
	})
}

// settle waits for this file's uploads and for the ones it shares with
// other files.
func (bfw *fileWriter) settle() error {
	err := bfw.storageGroup.Err()
	if err != nil {
		return err
	}

	for _, entry := range bfw.waits {
		if err := entry.wait(); err != nil {
			return err
		}
	}

	bfw.waits = nil

	return nil
}

// assumedRefs lists the parts among the given ones the store still has to
// confirm.
func (bfw *fileWriter) assumedRefs(parts []*proto.FilePart) []*proto.Ref {
	var refs []*proto.Ref
	for _, part := range parts {
		if part.Ref == nil {
			continue
		}

		if _, ok := bfw.assumed[string(part.Ref.Hash)]; ok {
			refs = append(refs, part.Ref)
		}
	}

	return refs
}

// storeFile stores a file object over parts, first having the store confirm
// the parts that were not uploaded and repairing the ones it lacks.
func (bfw *fileWriter) storeFile(obj *proto.Object, parts []*proto.FilePart) error {
	assumed := bfw.assumedRefs(parts)
	if bfw.confirmer == nil || len(assumed) == 0 {
		return bfw.store.Put(bfw.ctx, obj)
	}

	keys := make([]string, len(assumed))
	for i, ref := range assumed {
		keys[i] = string(ref.Hash)
	}
	defer bfw.window.drop(keys)

	for attempt := 0; ; attempt++ {
		missing, err := bfw.confirmer.PutAssuming(bfw.ctx, obj, assumed)
		if err != nil {
			return err
		}

		if len(missing) == 0 {
			if keeper, ok := bfw.store.(Keeper); ok {
				keeper.Keep(bfw.ctx, obj)
			}

			return nil
		}

		if attempt > 0 {
			return fmt.Errorf("store still lacks %d parts after they were uploaded", len(missing))
		}

		err = bfw.repair(missing)
		if err != nil {
			return err
		}
	}
}

// repair uploads assumed parts the store lacks, from the window or from
// the file, and fails with fileChangedError for parts the file no longer
// contains.
func (bfw *fileWriter) repair(missing []*proto.Ref) error {
	var changed []*proto.Ref

	for _, ref := range missing {
		key := string(ref.Hash)
		part := bfw.assumed[key]

		blob := bfw.window.take(key)
		if blob == nil {
			if part == nil || bfw.source == nil {
				changed = append(changed, ref)
				continue
			}

			chunk := make([]byte, part.Length)
			_, err := bfw.source.ReadAt(chunk, int64(part.Offset))
			if err != nil {
				changed = append(changed, ref)
				continue
			}

			var current *proto.Ref
			blob, current = bfw.seal(chunk)
			if !current.Equal(ref) {
				changed = append(changed, ref)
				continue
			}
		}

		bfw.upload(ref, blob, int(part.GetLength()))
		bfw.repaired++
	}

	err := bfw.settle()
	if err != nil {
		return err
	}

	if len(changed) > 0 {
		return &fileChangedError{refs: changed}
	}

	return nil
}

func (bfw *fileWriter) Ref() *proto.Ref {
	return bfw.ref
}

func (bfw *fileWriter) Write(p []byte) (int, error) {
	deferred := bfw.storageErr.Load()

	if deferred != nil {
		return 0, *deferred
	}

	written := len(p)

	for len(p) > 0 {
		bfw.grow(len(p))

		// a cut is forced at the profile's largest chunk, so there is always
		// room
		n := copy(bfw.buf[bfw.blobSize:], p)
		p = p[n:]

		scanned := bfw.blobSize
		bfw.blobSize += n

		for {
			cut := bfw.chunker.Scan(bfw.buf[:bfw.blobSize], scanned)
			if cut == 0 {
				break
			}

			rest := bfw.blobSize - cut
			bfw.split(cut)
			copy(bfw.buf[:rest], bfw.buf[cut:bfw.blobSize])
			bfw.blobSize = rest
			scanned = 0
		}
	}

	return written, nil
}

// grow makes room for n more bytes in the buffer, up to the profile's
// largest chunk, so a small file holds no more than it needs.
func (bfw *fileWriter) grow(n int) {
	largest := bfw.chunker.Profile.Max()
	if len(bfw.buf) == largest || bfw.blobSize+n <= len(bfw.buf) {
		return
	}

	grown := make([]byte, min(largest, max(2*len(bfw.buf), bfw.blobSize+n)))
	copy(grown, bfw.buf[:bfw.blobSize])
	bfw.buf = grown
}

func (bfw *fileWriter) object(file *proto.File) *proto.Object {
	obj := proto.NewObject(file)
	if bfw.key != nil {
		obj.KeyId = bfw.key.ID()
	}

	return obj
}

// inline is the file as one object holding its content, or nil when the
// content, sealed if there is a key, is too large for that.
func (bfw *fileWriter) inline() *proto.File {
	if len(bfw.parts) > 0 || bfw.blobSize > proto.InlineLimit {
		return nil
	}

	content := make([]byte, bfw.blobSize)
	copy(content, bfw.buf[:bfw.blobSize])

	file := &proto.File{Inline: content}
	if bfw.key != nil {
		file.Inline = bfw.key.SealInline(content)
		file.InlineEncryption = proto.Encryption_SEALED
	}

	if len(file.Inline) > proto.InlineLimit {
		return nil
	}

	return file
}

func (bfw *fileWriter) Close() (err error) {
	if file := bfw.inline(); file != nil {
		obj := bfw.object(file)
		bfw.ref = obj.Ref()

		err = bfw.store.Put(bfw.ctx, obj)
		if err == nil && bfw.uploaded != nil {
			atomic.AddInt64(bfw.uploaded, int64(bfw.blobSize))
		}

		return err
	}

	if bfw.blobSize > 0 {
		bfw.split(bfw.blobSize)
		bfw.blobSize = 0
		bfw.chunker.Reset()
	}

	bfw.check()

	// the store checks a file's parts, so the uploads must land first
	if err = bfw.settle(); err != nil {
		return err
	}

	if deferred := bfw.storageErr.Load(); deferred != nil {
		return *deferred
	}

	return bfw.putParts()
}

// PutParts stores a file over parts that store already holds, as a backup
// that cut those parts would, and returns the ref a tree node should
// carry. parts must not be empty; an empty file is stored with PutFile.
func PutParts(ctx context.Context, store ObjectStore, key *storekey.Key, parts []*proto.FilePart) (*proto.Ref, error) {
	writer := newFileWriter(ctx, store, key, 0, 0)
	writer.parts = parts

	if err := writer.putParts(); err != nil {
		return nil, err
	}

	return writer.Ref(), nil
}

// putParts stores the file object over the parts, as a tree of sub-file
// objects when there are too many.
func (bfw *fileWriter) putParts() error {
	// a file with a hole is always split: a reader that does not know
	// holes finds its parts fall short of the split lengths and refuses it
	if uint64(len(bfw.parts)) <= splitMax && !holed(bfw.parts) {
		file := bfw.object(&proto.File{Parts: bfw.parts})
		bfw.ref = file.Ref()

		return bfw.storeFile(file, bfw.parts)
	}

	var level []splitEntry

	for _, run := range cutRuns(len(bfw.parts), func(i int) *proto.Ref { return bfw.parts[i].Ref }) {
		parts := rebased(bfw.parts[run[0]:run[1]], -int64(bfw.parts[run[0]].Offset))

		leaf := bfw.object(&proto.File{Parts: parts})
		if err := bfw.storeFile(leaf, parts); err != nil {
			return err
		}

		last := parts[len(parts)-1]
		level = append(level, splitEntry{ref: leaf.Ref(), length: last.Offset + last.Length})
	}

	for depth := uint32(1); ; depth++ {
		if uint64(len(level)) <= splitMax {
			file := bfw.object(splitFile(level, depth))
			bfw.ref = file.Ref()

			return bfw.store.Put(bfw.ctx, file)
		}

		var up []splitEntry

		for _, run := range cutRuns(len(level), func(i int) *proto.Ref { return level[i].ref }) {
			entries := level[run[0]:run[1]]

			node := bfw.object(splitFile(entries, depth))
			if err := bfw.store.Put(bfw.ctx, node); err != nil {
				return err
			}

			var length uint64
			for _, entry := range entries {
				length += entry.length
			}

			up = append(up, splitEntry{ref: node.Ref(), length: length})
		}

		level = up
	}
}

// A file of more parts than splitMax is held by a tree of file objects.
// Each level is cut where an entry's ref hashes to a boundary, so an edit
// leaves the file objects around it as they were. Tests shrink the bounds.
var (
	splitMin uint64 = 256
	splitAvg uint64 = 1024
	splitMax uint64 = SplitFileSize / chunker.SmallestChunk
)

// rebased copies parts with their offsets moved by delta. The leaves of a
// measured split file count from their own start, so the same run of
// parts is the same object wherever in the file it lands.
func rebased(parts []*proto.FilePart, delta int64) []*proto.FilePart {
	out := make([]*proto.FilePart, len(parts))
	for i, part := range parts {
		out[i] = &proto.FilePart{Offset: uint64(int64(part.Offset) + delta), Length: part.Size(), Ref: part.Ref, Hole: part.Hole}
	}

	return out
}

// splitEntry is a sub-file object and the content bytes it holds.
type splitEntry struct {
	ref    *proto.Ref
	length uint64
}

func splitFile(entries []splitEntry, depth uint32) *proto.File {
	file := &proto.File{SplitDepth: depth}
	for _, entry := range entries {
		file.Splits = append(file.Splits, entry.ref)
		file.SplitLengths = append(file.SplitLengths, entry.length)
	}

	return file
}

// cutRuns cuts n entries into runs of splitMin to splitMax, ending a run
// at an entry whose ref is a boundary, and returns each run as [start, end).
func cutRuns(n int, ref func(i int) *proto.Ref) [][2]int {
	var (
		runs  [][2]int
		start int
	)

	for i := range n {
		size := uint64(i - start + 1)
		if size < splitMin {
			continue
		}

		if size >= splitMax || splitBoundary(ref(i)) {
			runs = append(runs, [2]int{start, i + 1})
			start = i + 1
		}
	}

	if start < n {
		runs = append(runs, [2]int{start, n})
	}

	return runs
}

func splitBoundary(ref *proto.Ref) bool {
	h := fnv.New64a()
	h.Write(ref.GetHash())

	return h.Sum64()%splitAvg == 0
}

var _ io.WriteCloser = new(fileWriter)

// holed reports whether parts hold a hole.
func holed(parts []*proto.FilePart) bool {
	return slices.ContainsFunc(parts, func(part *proto.FilePart) bool { return part.GetHole() > 0 })
}

// counted is parts with each hole's length in Length too, as readers count
// parts; parts without a hole are returned as they are.
func counted(parts []*proto.FilePart) []*proto.FilePart {
	if !holed(parts) {
		return parts
	}

	return rebased(parts, 0)
}

// ownParts is counted of the parts file holds itself, refusing a part
// longer than the blob it names can be.
func ownParts(file *proto.File) ([]*proto.FilePart, error) {
	for i, part := range file.GetParts() {
		if part.GetRef() != nil && part.GetLength() > proto.MaxDecoded {
			return nil, errors.Errorf("part %d of a file claims %d bytes, more than one blob holds", i, part.GetLength())
		}
	}

	return counted(file.GetParts()), nil
}

// FileParts returns a file's parts with its splits flattened, in order,
// each hole's length counted in Length; an inline file has none.
func FileParts(ctx context.Context, store Getter, file *proto.File) ([]*proto.FilePart, error) {
	var parts []*proto.FilePart

	err := walkRuns(ctx, store, nil, file, false, func(run fileRun) error {
		parts = append(parts, run.parts...)
		return nil
	})

	return parts, err
}

// blobParts calls add with the parts of every file object below file,
// visiting each once, so a sub-file object repeated through the tree costs
// one visit.
func blobParts(ctx context.Context, store Getter, file *proto.File, add func([]*proto.FilePart)) error {
	return walkRuns(ctx, store, nil, file, true, func(run fileRun) error {
		add(run.parts)
		return nil
	})
}

// maxSplitDepth bounds how many levels of file objects a split file's tree
// has below its root.
const maxSplitDepth = 8

// splitBatch is how many sub-file objects a walk reads at once.
const splitBatch = 16

// holder is a file object that holds parts directly, the first of them at
// index first of the parts it is listed with.
type holder struct {
	ref   *proto.Ref
	first int
}

// fileRun is the parts one file object holds, where they sit in the file.
type fileRun struct {
	ref   *proto.Ref
	parts []*proto.FilePart
}

// walkRuns calls visit with the runs of file, ref, in order, holding only
// the file objects on the way down to the one it visits; once skips a
// sub-file object visited already, as for gathering a file's blobs. It
// refuses parts that do not run back to back from offset 0 over the
// lengths the file records.
func walkRuns(ctx context.Context, store Getter, ref *proto.Ref, file *proto.File, once bool, visit func(fileRun) error) error {
	return walkRunsFrom(ctx, store, ref, file, once, 0, visit)
}

// walkRunsFrom is walkRuns passing over the measured splits that end at or
// before offset from without reading them.
func walkRunsFrom(ctx context.Context, store Getter, ref *proto.Ref, file *proto.File, once bool, from uint64, visit func(fileRun) error) error {
	w := &runWalk{ctx: ctx, store: store, visit: visit, from: from}
	if once {
		w.seen = map[string]bool{}
	}

	if err := w.walk(ref, file, 0, false, maxSplitDepth); err != nil {
		return err
	}

	if file.GetSplitDepth() > 0 && !once && w.next != sum(file.GetSplitLengths()) {
		return errors.Errorf("the parts of file %x do not run over its length", proto.NewObject(file).Ref().Hash)
	}

	return nil
}

type runWalk struct {
	ctx   context.Context
	store Getter
	visit func(fileRun) error
	seen  map[string]bool
	next  uint64
	from  uint64
}

// walk visits the runs below file; the parts of a measured split's leaves
// count from the leaf's own start, which rebase moves them by.
func (w *runWalk) walk(ref *proto.Ref, file *proto.File, start uint64, rebase bool, depth int) error {
	splits := file.GetSplits()
	if len(splits) == 0 {
		parts, err := ownParts(file)
		if err != nil {
			return err
		}

		if rebase {
			parts = rebased(parts, int64(start))
		}

		return w.run(ref, parts)
	}

	if depth == 0 {
		return errors.Errorf("file %x splits more than %d levels deep", proto.NewObject(file).Ref().Hash, maxSplitDepth)
	}

	measured := file.GetSplitDepth() > 0
	lengths := file.GetSplitLengths()

	if measured && len(lengths) != len(splits) {
		return errors.Errorf("file %x records %d lengths for %d splits", proto.NewObject(file).Ref().Hash, len(lengths), len(splits))
	}

	skipped := 0
	for measured && w.seen == nil && skipped < len(splits)-1 && w.next+lengths[skipped] <= w.from {
		w.next += lengths[skipped]
		skipped++
	}

	for first := skipped; first < len(splits); first += splitBatch {
		batch := splits[first:min(first+splitBatch, len(splits))]
		if w.seen != nil {
			batch = slices.DeleteFunc(slices.Clone(batch), func(split *proto.Ref) bool {
				seen := w.seen[string(split.GetHash())]
				w.seen[string(split.GetHash())] = true

				return seen
			})
		}

		objects, errs := ReadObjects(w.ctx, w.store, batch)

		for k, split := range batch {
			i := first + k

			sub, err := subFileOf(i, split, objects[k], errs[k])
			if err != nil {
				return err
			}

			at := w.next
			if !measured || w.seen != nil {
				at = start
			}

			if err := w.walk(split, sub, at, measured || rebase, depth-1); err != nil {
				return err
			}

			if measured && w.seen == nil && w.next != at+lengths[i] {
				return errors.Errorf("split %d (%x) of file does not hold the %d bytes recorded for it", i, split.GetHash(), lengths[i])
			}
		}
	}

	return nil
}

// run hands parts to visit once they follow the parts before them.
func (w *runWalk) run(ref *proto.Ref, parts []*proto.FilePart) error {
	if w.seen == nil {
		for i, part := range parts {
			if part.GetOffset() != w.next || part.Size() > math.MaxInt64-w.next {
				return errors.Errorf("part %d of file object %x at %d does not follow the part before it at %d", i, ref.GetHash(), part.GetOffset(), w.next)
			}

			w.next += part.Size()
		}
	}

	return w.visit(fileRun{ref: ref, parts: parts})
}

// loadSplits reads the sub-file objects of a split file together.
func loadSplits(ctx context.Context, store Getter, splits []*proto.Ref) ([]*proto.File, error) {
	objects, errs := ReadObjects(ctx, store, splits)

	files := make([]*proto.File, len(splits))
	for i, split := range splits {
		var err error
		if files[i], err = subFileOf(i, split, objects[i], errs[i]); err != nil {
			return nil, err
		}
	}

	return files, nil
}

// subFileOf is the sub-file object read for split i of a file.
func subFileOf(i int, split *proto.Ref, obj *proto.Object, err error) (*proto.File, error) {
	if err != nil {
		return nil, errors.Wrapf(err, "split %d (%x) of file", i, split.GetHash())
	}

	if obj.GetFile() == nil {
		return nil, errors.Errorf("split %d (%x) of file is not a file object", i, split.GetHash())
	}

	return obj.GetFile(), nil
}

func loadSplit(ctx context.Context, store Getter, i int, split *proto.Ref) (*proto.File, error) {
	obj, err := store.Get(ctx, split)
	if err != nil {
		return nil, errors.Wrapf(err, "split %d (%x) of file", i, split.GetHash())
	}

	if obj.GetFile() == nil {
		return nil, errors.Errorf("split %d (%x) of file is not a file object", i, split.GetHash())
	}

	return obj.GetFile(), nil
}

// SubFiles calls visit with every file object of a split file's tree
// below file, loading only the ones that are split themselves.
func SubFiles(ctx context.Context, store Getter, file *proto.File, visit func(ref *proto.Ref) error) error {
	var (
		objects []*proto.Object
		errs    []error
	)

	if file.GetSplitDepth() > 1 {
		objects, errs = ReadObjects(ctx, store, file.GetSplits())
	}

	for i, split := range file.GetSplits() {
		if err := visit(split); err != nil {
			return err
		}

		if objects == nil {
			continue
		}

		sub, err := subFileOf(i, split, objects[i], errs[i])
		if err != nil {
			return err
		}

		if err := SubFiles(ctx, store, sub, visit); err != nil {
			return err
		}
	}

	return nil
}

func newFileReader(ctx context.Context, store ObjectStore, file *proto.File, key *storekey.Key) *fileReader {
	reader := &fileReader{
		store: store,
		file:  file,
		key:   key,
		ctx:   ctx,
		total: -1,
	}

	if streams, ok := store.(PartReader); ok {
		reader.streams = streams
		reader.ref = proto.NewObject(file).Ref()
	}

	return reader
}

type fileReader struct {
	store ObjectStore
	// streams, when set, fetches the parts in place of Get, which a store
	// server answers for no blob; ref is then the file's
	streams PartReader
	ref     *proto.Ref
	file    *proto.File
	key     *storekey.Key
	// all is every part, once something needed them all, and allHeld the
	// file objects holding them
	all     []*proto.FilePart
	allHeld []holder
	inline  []byte
	// parts is the run of parts a read is in: one sub-file object's of a
	// measured split file, all of them otherwise; held are the file
	// objects holding them
	parts     []*proto.FilePart
	held      []holder
	partIndex int
	blob      *proto.Object
	offset    int64
	total     int64
	ctx       context.Context
}

func (bfr *fileReader) search(index int) bool {
	part := bfr.parts[index]

	return bfr.offset <= int64(part.Offset+part.Length-1)
}

// size is the file's length, known once measure or getFileParts ran.
func (bfr *fileReader) size() int64 {
	return bfr.total
}

// measure learns the file's length, without loading any sub-file object
// when the file records their lengths.
func (bfr *fileReader) measure(ctx context.Context) error {
	if bfr.total >= 0 {
		return nil
	}

	if bfr.file.GetSplitDepth() > 0 {
		bfr.total = int64(sum(bfr.file.GetSplitLengths()))

		return nil
	}

	if len(bfr.file.GetSplits()) == 0 {
		_, err := bfr.getFileParts(ctx)
		return err
	}

	var end uint64

	err := walkRuns(ctx, bfr.store, bfr.ref, bfr.file, false, func(run fileRun) error {
		if len(run.parts) > 0 {
			last := run.parts[len(run.parts)-1]
			end = last.Offset + last.Length
		}

		return nil
	})
	if err != nil {
		return err
	}

	bfr.total = int64(end)

	return nil
}

// locate makes parts the run holding offset, loading the one sub-file
// object on the way down to it.
func (bfr *fileReader) locate(ctx context.Context) error {
	if bfr.partIndex < len(bfr.parts) {
		part := bfr.parts[bfr.partIndex]
		if bfr.offset >= int64(part.Offset) && bfr.offset < int64(part.Offset+part.Length) {
			return nil
		}
	}

	bfr.blob = nil

	if !runHolds(bfr.parts, bfr.offset) {
		parts, held, err := bfr.partsAt(ctx, uint64(bfr.offset))
		if err != nil {
			return err
		}

		bfr.parts, bfr.held = parts, held
	}

	bfr.partIndex = sort.Search(len(bfr.parts), bfr.search)

	if bfr.partIndex == len(bfr.parts) || bfr.offset < int64(bfr.parts[bfr.partIndex].Offset) {
		return errors.Errorf("no part of file %x holds offset %d", bfr.fileRef(), bfr.offset)
	}

	return nil
}

func runHolds(parts []*proto.FilePart, offset int64) bool {
	if len(parts) == 0 {
		return false
	}

	last := parts[len(parts)-1]

	return offset >= int64(parts[0].Offset) && offset < int64(last.Offset+last.Length)
}

func (bfr *fileReader) partsAt(ctx context.Context, offset uint64) ([]*proto.FilePart, []holder, error) {
	if len(bfr.file.GetSplits()) == 0 {
		parts, err := bfr.getFileParts(ctx)
		return parts, bfr.allHeld, err
	}

	if bfr.file.GetSplitDepth() == 0 {
		return bfr.unmeasuredPartsAt(ctx, offset)
	}

	file := bfr.file
	var (
		start uint64
		ref   *proto.Ref
	)

	length := sum(file.GetSplitLengths())

	for file.GetSplitDepth() > 0 {
		lengths := file.GetSplitLengths()
		if len(lengths) == 0 || len(lengths) != len(file.GetSplits()) || sum(lengths) != length {
			return nil, nil, errors.Errorf("a split of file %x does not hold the length recorded for it", bfr.fileRef())
		}

		i := 0
		for ; i < len(lengths)-1 && offset >= start+lengths[i]; i++ {
			start += lengths[i]
		}

		ref = file.GetSplits()[i]

		sub, err := loadSplit(ctx, bfr.store, i, ref)
		if err != nil {
			return nil, nil, errors.Wrapf(err, "file %x", bfr.fileRef())
		}

		file, length = sub, lengths[i]
	}

	if end, ok := contiguous(file.GetParts()); !ok || end != length {
		return nil, nil, errors.Errorf("a split of file %x does not hold the length recorded for it", bfr.fileRef())
	}

	return rebased(file.GetParts(), int64(start)), []holder{{ref: ref}}, nil
}

// unmeasuredPartsAt is partsAt for a split file that records no lengths,
// walking its runs up to the one holding offset.
func (bfr *fileReader) unmeasuredPartsAt(ctx context.Context, offset uint64) ([]*proto.FilePart, []holder, error) {
	var found *fileRun

	err := walkRuns(ctx, bfr.store, bfr.ref, bfr.file, false, func(run fileRun) error {
		if runHolds(run.parts, int64(offset)) {
			found = &run
			return errRunFound
		}

		return nil
	})
	if err != nil && !errors.Is(err, errRunFound) {
		return nil, nil, err
	}

	if found == nil {
		return nil, nil, errors.Errorf("no part of file %x holds offset %d", bfr.fileRef(), offset)
	}

	return found.parts, []holder{{ref: found.ref}}, nil
}

var errRunFound = errors.New("run found")

type partResponse struct {
	index int
	blob  *proto.Blob
}

type partRequest struct {
	index int
	part  *proto.FilePart
}

func (bfr *fileReader) fileRef() []byte {
	return proto.NewObject(bfr.file).Ref().Hash
}

// getPart fetches one part's blob and fails on a missing or mistyped object.
// Inline content is a single part without a ref; a hole has no
// blob.
func (bfr *fileReader) getPart(ctx context.Context, index int, part *proto.FilePart) (*proto.Blob, error) {
	if part.Hole > 0 {
		return nil, nil
	}

	if part.Ref == nil {
		return &proto.Blob{Data: bfr.inline}, nil
	}

	obj, err := bfr.stored(ctx, index)
	if err != nil {
		return nil, errors.Wrapf(err, "part %d (%x) of file %x", index, part.Ref.Hash, bfr.fileRef())
	}

	data, err := bfr.openPart(index, part, obj)
	if err != nil {
		return nil, err
	}

	return &proto.Blob{Data: data}, nil
}

// stored fetches the stored object of part index of the run, through the
// stream of the file object holding it when the store streams parts.
func (bfr *fileReader) stored(ctx context.Context, index int) (*proto.Object, error) {
	if bfr.streams == nil {
		return bfr.store.Get(ctx, bfr.parts[index].Ref)
	}

	k := sort.Search(len(bfr.held), func(k int) bool { return bfr.held[k].first > index }) - 1
	in, end := bfr.held[k], len(bfr.parts)

	if k+1 < len(bfr.held) {
		end = bfr.held[k+1].first
	}

	want := index - in.first

	skip := make([]int, 0, end-in.first-1)
	for i := range end - in.first {
		if i != want {
			skip = append(skip, i)
		}
	}

	var (
		mtx sync.Mutex
		obj *proto.Object
	)

	err := bfr.streams.ReadParts(ctx, in.ref, skip, func(i int, streamed *proto.Object) error {
		if i != want {
			return errors.Errorf("file %x streamed part %d, not %d", in.ref.Hash, i, want)
		}

		mtx.Lock()
		obj = streamed
		mtx.Unlock()

		return nil
	})
	if err != nil {
		return nil, err
	}

	if obj == nil {
		return nil, errors.Wrapf(ErrNotFound, "file %x streamed no part %d", in.ref.Hash, want)
	}

	return obj, nil
}

// openPart returns the plaintext of a part's stored object.
func (bfr *fileReader) openPart(index int, part *proto.FilePart, obj *proto.Object) ([]byte, error) {
	var data []byte
	var err error

	switch {
	case obj.Sealed() != nil:
		if !obj.Sealed().SealedRef().Equal(part.Ref) {
			return nil, errors.Errorf("part %d (%x) of file %x does not hash to its ref", index, part.Ref.Hash, bfr.fileRef())
		}

		if bfr.key == nil {
			return nil, errors.Wrapf(storekey.ErrNoKey, "part %d (%x) of file %x", index, part.Ref.Hash, bfr.fileRef())
		}

		data, err = OpenBlob(bfr.key, obj.Sealed())
		if err != nil {
			return nil, errors.Wrapf(err, "part %d (%x) of file %x", index, part.Ref.Hash, bfr.fileRef())
		}
	case obj.GetBlob() != nil:
		if !proto.NewObject(obj.GetBlob()).Ref().Equal(part.Ref) {
			return nil, errors.Errorf("part %d (%x) of file %x does not hash to its ref", index, part.Ref.Hash, bfr.fileRef())
		}

		data = obj.GetBlob().Data
	default:
		return nil, errors.Errorf("part %d (%x) of file %x is not a blob", index, part.Ref.Hash, bfr.fileRef())
	}

	if uint64(len(data)) != part.Length {
		return nil, errors.Errorf("part %d (%x) of file %x has %d bytes, expected %d", index, part.Ref.Hash, bfr.fileRef(), len(data), part.Length)
	}

	return data, nil
}

// getFileParts loads every part of the file and makes them the run reads
// work through.
func (bfr *fileReader) getFileParts(ctx context.Context) ([]*proto.FilePart, error) {
	if bfr.all != nil {
		return bfr.all, nil
	}

	parts, held, err := bfr.loadParts(ctx)
	if err != nil {
		return nil, err
	}

	end, ok := contiguous(parts)
	if !ok || bfr.file.GetSplitDepth() > 0 && end != sum(bfr.file.GetSplitLengths()) {
		return nil, errors.Errorf("the parts of file %x do not run back to back over its length", bfr.fileRef())
	}

	bfr.all, bfr.allHeld = parts, held
	bfr.parts, bfr.held = parts, held
	bfr.partIndex = 0
	bfr.blob = nil
	bfr.total = 0

	if len(parts) > 0 {
		last := parts[len(parts)-1]
		bfr.total = int64(last.Offset + last.Length)
	}

	return parts, nil
}

// contiguous returns where parts end and whether they run back to back
// from 0.
func contiguous(parts []*proto.FilePart) (uint64, bool) {
	var end uint64

	for _, part := range parts {
		if part.GetOffset() != end {
			return end, false
		}

		end += part.Size()
	}

	return end, true
}

func sum(lengths []uint64) uint64 {
	var total uint64
	for _, length := range lengths {
		total += length
	}

	return total
}

func (bfr *fileReader) loadParts(ctx context.Context) ([]*proto.FilePart, []holder, error) {
	whole := []holder{{ref: bfr.ref}}

	switch {
	case len(bfr.file.Inline) > 0:
		bfr.inline = bfr.file.Inline

		if bfr.file.InlineEncryption == proto.Encryption_SEALED {
			if bfr.key == nil {
				return nil, nil, errors.Wrapf(storekey.ErrNoKey, "inline content of file %x", bfr.fileRef())
			}

			inline, err := bfr.key.OpenInline(bfr.file.Inline)
			if err != nil {
				return nil, nil, errors.Wrapf(err, "inline content of file %x", bfr.fileRef())
			}

			bfr.inline = inline
		}

		return []*proto.FilePart{{Offset: 0, Length: uint64(len(bfr.inline))}}, whole, nil
	case len(bfr.file.Splits) > 0:
		var (
			parts []*proto.FilePart
			held  []holder
		)

		err := walkRuns(ctx, bfr.store, bfr.ref, bfr.file, false, func(run fileRun) error {
			held = append(held, holder{ref: run.ref, first: len(parts)})
			parts = append(parts, run.parts...)

			return nil
		})

		return parts, held, err
	case bfr.file.Parts != nil:
		parts, err := ownParts(bfr.file)
		return parts, whole, err
	default:
		return []*proto.FilePart{}, whole, nil
	}
}

// WriteTo streams the file from the read offset on, holding one file
// object's run of parts at a time.
func (bfr *fileReader) WriteTo(writer io.Writer) (int64, error) {
	if len(bfr.file.GetSplits()) == 0 {
		parts, err := bfr.getFileParts(bfr.ctx)
		if err != nil {
			return 0, err
		}

		return bfr.writeRun(writer, parts)
	}

	var written int64

	err := walkRunsFrom(bfr.ctx, bfr.store, bfr.ref, bfr.file, false, uint64(bfr.offset), func(run fileRun) error {
		bfr.parts, bfr.held, bfr.partIndex = run.parts, []holder{{ref: run.ref}}, 0

		n, err := bfr.writeRun(writer, run.parts)
		written += n

		return err
	})

	return written, err
}

// writeRun writes the parts of the run reads are in from the read offset
// on, fetching up to readWindow parts ahead of the writer, so memory stays
// bounded whatever the part latency.
func (bfr *fileReader) writeRun(writer io.Writer, fileParts []*proto.FilePart) (int64, error) {
	bfr.blob = nil
	first := sort.Search(len(fileParts), func(i int) bool {
		return bfr.offset < int64(fileParts[i].Offset+fileParts[i].Length)
	})

	type fetched struct {
		blob *proto.Blob
		err  error
	}

	ahead := newPrefetch(bfr.ctx, first, len(fileParts), func(i int) int64 { return partBytes(fileParts[i]) }, func(ctx context.Context, i int) fetched {
		blob, err := bfr.getPart(ctx, i, fileParts[i])
		return fetched{blob, err}
	})
	defer ahead.stop()

	var written int64

	for i := first; i < len(fileParts); i++ {
		got, err := ahead.take()
		if err == nil {
			err = got.err
		}

		if err != nil {
			return written, err
		}

		var n int64

		if part := fileParts[i]; part.Hole > 0 {
			n, err = writeZeros(writer, int64(part.Offset+part.Length)-bfr.offset)
		} else {
			var m int
			m, err = writer.Write(got.blob.Data[bfr.offset-int64(part.Offset):])
			n = int64(m)
		}

		written += n
		bfr.offset += n

		if err != nil {
			return written, err
		}
	}

	return written, nil
}

// writeZeros writes n zero bytes to w, a buffer at a time.
func writeZeros(w io.Writer, n int64) (int64, error) {
	var written int64

	for written < n {
		m, err := w.Write(zeroes[:min(int64(len(zeroes)), n-written)])
		written += int64(m)

		if err != nil {
			return written, err
		}
	}

	return written, nil
}

func (bfr *fileReader) Read(b []byte) (n int, err error) {
	if err := bfr.measure(bfr.ctx); err != nil {
		return 0, err
	}

	if bfr.offset >= bfr.size() {
		return 0, io.EOF
	}

	if err := bfr.locate(bfr.ctx); err != nil {
		return 0, err
	}

	n = len(b)

	part := bfr.parts[bfr.partIndex]

	relativeOffset := bfr.offset - int64(part.Offset)

	bytesRemaining := int64(part.Length) - relativeOffset

	if n == 0 {
		return 0, ErrEmptyBuffer
	}

	// a read stops at the part boundary and returns short
	if n > int(bytesRemaining) {
		n = int(bytesRemaining)
	}

	if part.Hole > 0 {
		clear(b[:n])
	} else {
		if bfr.blob == nil {
			blob, err := bfr.getPart(bfr.ctx, bfr.partIndex, part)
			if err != nil {
				return 0, err
			}

			bfr.blob = proto.NewObject(blob)
		}

		copy(b, bfr.blob.GetBlob().Data[relativeOffset:relativeOffset+int64(n)])
	}

	if relativeOffset+int64(n) == int64(part.Length) {
		bfr.blob = nil
		bfr.partIndex++
	}

	bfr.offset += int64(n)

	return
}

func (bfr *fileReader) Seek(offset int64, whence int) (int64, error) {
	if err := bfr.measure(bfr.ctx); err != nil {
		return 0, err
	}

	switch whence {
	case io.SeekStart:
		bfr.offset = offset
	case io.SeekCurrent:
		bfr.offset += offset
	case io.SeekEnd:
		bfr.offset = bfr.size() + offset
	default:
		return bfr.offset, errors.New("invalid whence value")
	}

	if bfr.offset < 0 || bfr.offset > bfr.size() {
		return bfr.offset, ErrIllegalOffset
	}

	return bfr.offset, nil
}

var _ io.ReadSeeker = (*fileReader)(nil)
