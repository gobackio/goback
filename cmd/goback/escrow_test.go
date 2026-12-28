package main

import (
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestDeleteEscrowRemovesTheCopiesOfTheKeyNamed(t *testing.T) {
	if testing.Short() {
		t.Skip("builds the binary")
	}

	home := t.TempDir()
	for _, dir := range []string{"store", "index"} {
		require.NoError(t, os.Mkdir(filepath.Join(home, dir), 0o755))
	}
	c := &tool{t: t, bin: buildCLI(t), home: home}

	c.run("key", "new", "--out", "store.key", "s1")
	keyID := strings.TrimSpace(c.run("key", "id", "--key", "store.key"))
	c.run("key", "escrow", "--key", "store.key", "--passphrase", "correct horse battery", "--upload")

	deleted := func() int {
		out, logs, code := c.runJSON("key", "delete-escrow", "--key-id", keyID)
		require.Zero(t, code, logs)

		var result struct {
			KeyID   string `json:"key_id"`
			Deleted int    `json:"deleted"`
		}
		require.NoError(t, json.Unmarshal([]byte(out), &result), out)
		require.Equal(t, keyID, result.KeyID)

		return result.Deleted
	}

	require.Equal(t, 1, deleted())
	require.Zero(t, deleted())
}
