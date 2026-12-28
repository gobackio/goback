package postgres

import "os"

// shareOwner does nothing on Windows, where the data directory's ACL
// decides who reads the files beside it.
func shareOwner(*os.File, string) error { return nil }
