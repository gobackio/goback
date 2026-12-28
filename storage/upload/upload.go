// Package upload is the upload file: objects a client sends a store in one
// piece, each after the ones among them it references. A Writer writes
// one, a Reader reads it back, and Ingest stores what it holds.
package upload

import (
	"bufio"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"

	"github.com/gobackio/goback/backup"
	"github.com/gobackio/goback/progress"
	"github.com/gobackio/goback/proto"

	"golang.org/x/sync/semaphore"
	gproto "google.golang.org/protobuf/proto"
)

// magic starts every upload file.
const magic = "goback-upload/2\n"

// MaxObject is the largest object an upload file holds.
const MaxObject = 32 << 20

// ErrInvalid is an upload file that can't be read.
var ErrInvalid = errors.New("invalid upload file")

// Writer writes an upload file: each object as it travels, a proto.Stored,
// as a varint of its length and its bytes.
type Writer struct {
	w io.Writer
	n int64
}

// NewWriter starts an upload file on w.
func NewWriter(w io.Writer) (*Writer, error) {
	n, err := io.WriteString(w, magic)

	return &Writer{w: w, n: int64(n)}, err
}

// Write appends obj, which must come after the objects of the file it
// references.
func (w *Writer) Write(obj *proto.Object) error {
	stored, err := obj.Encoded()
	if err != nil {
		return err
	}

	data, err := gproto.Marshal(stored)
	if err != nil {
		return err
	}

	if len(data) > MaxObject {
		return fmt.Errorf("object %x is %d bytes, more than an upload file holds", obj.Ref().GetHash(), len(data))
	}

	var size [binary.MaxVarintLen64]byte
	n, err := w.w.Write(size[:binary.PutUvarint(size[:], uint64(len(data)))])
	w.n += int64(n)

	if err != nil {
		return err
	}

	n, err = w.w.Write(data)
	w.n += int64(n)

	return err
}

// Len is how many bytes the file has so far.
func (w *Writer) Len() int64 { return w.n }

// Reader reads an upload file.
type Reader struct {
	r    *bufio.Reader
	read int64
}

// NewReader starts reading the upload file r.
func NewReader(r io.Reader) (*Reader, error) {
	rd := &Reader{r: bufio.NewReader(r)}

	head := make([]byte, len(magic))
	if _, err := io.ReadFull(rd.r, head); err != nil {
		return nil, truncated(err)
	}

	if string(head) != magic {
		return nil, fmt.Errorf("%w: it doesn't start like one", ErrInvalid)
	}

	rd.read = int64(len(magic))

	return rd, nil
}

// Next returns the next object, or io.EOF after the last.
func (r *Reader) Next() (*proto.Object, error) {
	stored, decoded, err := r.next()
	if err != nil {
		return nil, err
	}

	return within(stored, decoded)
}

// next returns the next object as the file holds it, and what decoding it
// takes.
func (r *Reader) next() (*proto.Stored, int, error) {
	size, err := binary.ReadUvarint(r.r)
	if err == io.EOF {
		return nil, 0, io.EOF
	}

	if err != nil {
		return nil, 0, truncated(err)
	}

	if size > MaxObject {
		return nil, 0, fmt.Errorf("%w: an object of %d bytes", ErrInvalid, size)
	}

	data := make([]byte, size)
	if _, err := io.ReadFull(r.r, data); err != nil {
		return nil, 0, truncated(err)
	}

	r.read += int64(uvarintLen(size)) + int64(size)

	stored := &proto.Stored{}
	if err := gproto.Unmarshal(data, stored); err != nil {
		return nil, 0, fmt.Errorf("%w: %v", ErrInvalid, err)
	}

	decoded, err := stored.DecodedSize()
	if err != nil {
		return nil, 0, fmt.Errorf("%w: %w", ErrInvalid, err)
	}

	return stored, decoded, nil
}

// within decodes stored, refusing one that decodes to more than decoded.
func within(stored *proto.Stored, decoded int) (*proto.Object, error) {
	obj, err := stored.ObjectWithin(decoded)
	if err != nil {
		return nil, fmt.Errorf("%w: %w", ErrInvalid, err)
	}

	return obj, nil
}

// Read is how many bytes of the file Next has read.
func (r *Reader) Read() int64 { return r.read }

// truncated is ErrInvalid for a file that ends early; other errors are the
// reader's own.
func truncated(err error) error {
	if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) {
		return fmt.Errorf("%w: it ends early", ErrInvalid)
	}

	return err
}

func uvarintLen(v uint64) int {
	var buf [binary.MaxVarintLen64]byte

	return binary.PutUvarint(buf[:], v)
}

// Ingest stores about batchBytes of objects at once, and at most
// batchObjects.
const (
	batchBytes   = 8 << 20
	batchObjects = 4096
)

// Ingested is what Ingest did: the objects the file held, and how many of
// them the store didn't hold already. Commits are the commits the file
// held, in its order, which Ingest leaves for the caller to put together.
type Ingested struct {
	Objects, Stored int64
	Commits         []*proto.Object
}

const (
	// MaxCommits is the most commits an upload file holds.
	MaxCommits = 1000
	// MaxCommitBytes is the most bytes the commits of an upload file take
	// together, which Ingest holds until the file ends.
	MaxCommitBytes = 16 << 20
)

// Ingest stores the objects of the upload file r in b, a batch at a time,
// skipping those b holds already, so ingesting a file twice stores it once.
// It asks b about at most 4,096 refs at once. The commits the file holds,
// at most MaxCommits of at most MaxCommitBytes together, are not stored
// but answered in Ingested.Commits.
// Decoding takes room from room, which other users of room share, until
// the batch is stored or, for commits, until Ingest returns. Ingest holds
// none while it waits for room, so room must fit the most one object
// decodes to beside MaxCommitBytes.
// It reports its progress as progress.OpIngest, bytes counting the file's
// bytes against size.
func Ingest(ctx context.Context, r io.Reader, size int64, b backup.Batcher, room *semaphore.Weighted) (Ingested, error) {
	var done Ingested

	rd, err := NewReader(r)
	if err != nil {
		return done, err
	}

	var batchRoom, commitRoom int64
	defer func() { room.Release(batchRoom + commitRoom) }()

	phase := progress.Start(ctx, progress.OpIngest, progress.PhaseIngest, 0, size)
	defer phase.Finish()

	var (
		batch       []*proto.Object
		bytes       int
		commitBytes int
		read        = rd.Read()
	)

	flush := func() error {
		if len(batch) == 0 {
			return nil
		}

		refs := make([]*proto.Ref, len(batch))
		for i, obj := range batch {
			refs[i] = obj.Ref()
		}

		missing, err := b.Missing(ctx, refs)
		if err != nil {
			return err
		}

		lacks := make(map[string]bool, len(missing))
		for _, ref := range missing {
			lacks[string(ref.GetHash())] = true
		}

		var put []*proto.Object
		for _, obj := range batch {
			if lacks[string(obj.Ref().GetHash())] {
				put = append(put, obj)
			}
		}

		if len(put) > 0 {
			if err := b.PutObjects(ctx, put); err != nil {
				return err
			}
		}

		done.Objects += int64(len(batch))
		done.Stored += int64(len(put))
		phase.Add(int64(len(batch)), rd.Read()-read)
		read = rd.Read()
		batch, bytes = nil, 0
		room.Release(batchRoom)
		batchRoom = 0

		return nil
	}

	for {
		stored, decoded, err := rd.next()
		if err == io.EOF {
			break
		}

		if err != nil {
			return done, err
		}

		if !room.TryAcquire(int64(decoded)) {
			if err := flush(); err != nil {
				return done, err
			}

			room.Release(commitRoom)

			if err := room.Acquire(ctx, int64(decoded)+commitRoom); err != nil {
				commitRoom = 0
				return done, err
			}
		}

		obj, err := within(stored, decoded)
		if err != nil {
			room.Release(int64(decoded))
			return done, err
		}

		if obj.GetCommit() != nil {
			commitRoom += int64(decoded)

			if len(done.Commits) == MaxCommits {
				return done, fmt.Errorf("%w: it holds more than %d commits", ErrInvalid, MaxCommits)
			}

			if commitBytes += gproto.Size(obj); commitBytes > MaxCommitBytes || commitRoom > MaxCommitBytes {
				return done, fmt.Errorf("%w: its commits take more than %d bytes", ErrInvalid, MaxCommitBytes)
			}

			done.Commits = append(done.Commits, obj)
			done.Objects++

			continue
		}

		batchRoom += int64(decoded)
		batch = append(batch, obj)
		bytes += gproto.Size(obj)

		if bytes >= batchBytes || len(batch) >= batchObjects {
			if err := flush(); err != nil {
				return done, err
			}
		}
	}

	return done, flush()
}
