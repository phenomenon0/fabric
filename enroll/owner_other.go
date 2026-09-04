//go:build !(aix || darwin || dragonfly || freebsd || linux || netbsd || openbsd || solaris)

package enroll

import "os"

// Platforms without a portable uid still enforce directory identity, type,
// and private permissions.
func ownedByCurrentUser(os.FileInfo) bool { return true }
