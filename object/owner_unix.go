//go:build aix || darwin || dragonfly || freebsd || linux || netbsd || openbsd || solaris

package object

import (
	"os"
	"syscall"
)

func ownedByCurrentUser(info os.FileInfo) bool {
	st, ok := info.Sys().(*syscall.Stat_t)
	return ok && st.Uid == uint32(os.Geteuid())
}
