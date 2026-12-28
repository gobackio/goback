package storage

import (
	"fmt"

	"github.com/gobackio/goback/storage/upload"

	"golang.org/x/sync/semaphore"
)

const (
	// MinDecodeBudget is the smallest DecodeBudget: what one request may
	// decode beside the commits an upload file holds.
	MinDecodeBudget = decodedPerRequest + upload.MaxCommitBytes
	// DefaultDecodeBudget is the budget Stores without one share.
	DefaultDecodeBudget = 1 << 30
)

// DecodeBudget is the most bytes the objects clients send may take to
// decode at once; a request waits until its objects fit. Give one to every
// Store whose requests it bounds together.
type DecodeBudget struct {
	room *semaphore.Weighted
}

// NewDecodeBudget returns a budget of bytes, which must be at least
// MinDecodeBudget.
func NewDecodeBudget(bytes int64) (*DecodeBudget, error) {
	if bytes < MinDecodeBudget {
		return nil, fmt.Errorf("a decode budget of %d bytes is below the %d one request may need", bytes, MinDecodeBudget)
	}

	return &DecodeBudget{room: semaphore.NewWeighted(bytes)}, nil
}

var sharedBudget = &DecodeBudget{room: semaphore.NewWeighted(DefaultDecodeBudget)}

func (s *Store) decoding() *semaphore.Weighted {
	if s.Decoding == nil {
		return sharedBudget.room
	}

	return s.Decoding.room
}
