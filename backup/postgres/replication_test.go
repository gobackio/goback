package postgres

import (
	"fmt"
	"testing"

	"github.com/jackc/pgx/v5/pgconn"
	"github.com/stretchr/testify/require"
)

func TestRemovedWALIsKnownByItsCodeInAnyLanguage(t *testing.T) {
	removed := &pgconn.PgError{Severity: "FEHLER", Code: "58P01", Message: "angefordertes WAL-Segment 000000010000000000000003 wurde schon entfernt"}

	require.True(t, isRemovedWAL(fmt.Errorf("receiving: %w", removed)))
	require.False(t, isRemovedWAL(&pgconn.PgError{Code: "57P01", Message: "terminating connection due to administrator command"}))
}
