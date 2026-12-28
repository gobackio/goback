//go:build !windows

package backup

import "bytes"

// sameSecurity reports whether two security descriptors are the same.
func sameSecurity(a, b []byte) bool {
	return bytes.Equal(a, b)
}
