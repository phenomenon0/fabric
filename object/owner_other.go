//go:build !(aix || darwin || dragonfly || freebsd || linux || netbsd || openbsd || solaris)

package object

import "os"

// Platforms without a portable uid on os.FileInfo still enforce that the root
// and shards are real private directories.
func ownedByCurrentUser(os.FileInfo) bool { return true }
