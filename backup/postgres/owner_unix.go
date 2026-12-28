//go:build !windows

package postgres

import (
	"os"
	"syscall"
)

// shareOwner gives f the owner of dir when the process runs as root, so
// the server that owns a data directory a root process restored reads it.
func shareOwner(f *os.File, dir string) error {
	if os.Geteuid() != 0 {
		return nil
	}

	info, err := os.Stat(dir)
	if err != nil {
		return err
	}

	st, ok := info.Sys().(*syscall.Stat_t)
	if !ok {
		return nil
	}

	return f.Chown(int(st.Uid), int(st.Gid))
}
