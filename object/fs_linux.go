//go:build linux

package object

import (
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"

	"golang.org/x/sys/unix"
)

// The CAS remains rooted at this descriptor after Open.  Every operation below
// uses *at(2), so swapping the configured pathname (or a shard underneath it)
// after Open cannot redirect a read, write, rename, or unlink outside the CAS.
// O_NOFOLLOW covers the final path component; intermediate components are
// descriptors rather than paths.
func openDirNoFollow(path string) (*os.File, error) {
	fd, err := unix.Open(path, unix.O_RDONLY|unix.O_DIRECTORY|unix.O_CLOEXEC|unix.O_NOFOLLOW, 0)
	if err != nil {
		return nil, err
	}
	return os.NewFile(uintptr(fd), path), nil
}

func openDirAt(parent *os.File, name string) (*os.File, error) {
	fd, err := unix.Openat(int(parent.Fd()), name, unix.O_RDONLY|unix.O_DIRECTORY|unix.O_CLOEXEC|unix.O_NOFOLLOW, 0)
	if err != nil {
		return nil, err
	}
	return os.NewFile(uintptr(fd), filepath.Join(parent.Name(), name)), nil
}

func ensurePrivateDirAt(parent *os.File, name string) (*os.File, error) {
	if err := unix.Mkdirat(int(parent.Fd()), name, 0o700); err != nil && !errors.Is(err, unix.EEXIST) {
		return nil, err
	}
	dir, err := openDirAt(parent, name)
	if err != nil {
		return nil, err
	}
	info, err := dir.Stat()
	if err != nil {
		_ = dir.Close()
		return nil, err
	}
	if !info.IsDir() || !ownedByCurrentUser(info) {
		_ = dir.Close()
		return nil, fmt.Errorf("fabric/object: %s is not a private directory", name)
	}
	if info.Mode().Perm() != 0o700 {
		if err := dir.Chmod(0o700); err != nil {
			_ = dir.Close()
			return nil, err
		}
		info, err = dir.Stat()
		if err != nil {
			_ = dir.Close()
			return nil, err
		}
		if info.Mode().Perm() != 0o700 {
			_ = dir.Close()
			return nil, fmt.Errorf("fabric/object: %s remained at permissions %04o after securing it", name, info.Mode().Perm())
		}
	}
	return dir, nil
}

func createTempAt(dir *os.File, prefix string) (*os.File, string, error) {
	for range 64 {
		var entropy [16]byte
		if _, err := rand.Read(entropy[:]); err != nil {
			return nil, "", err
		}
		name := prefix + hex.EncodeToString(entropy[:])
		fd, err := unix.Openat(int(dir.Fd()), name, unix.O_RDWR|unix.O_CREAT|unix.O_EXCL|unix.O_CLOEXEC|unix.O_NOFOLLOW, 0o600)
		if errors.Is(err, unix.EEXIST) {
			continue
		}
		if err != nil {
			return nil, "", err
		}
		f := os.NewFile(uintptr(fd), filepath.Join(dir.Name(), name))
		// An advisory lock distinguishes a live staging file from a crash
		// orphan. If this filesystem does not offer flock, cleanup conservatively
		// leaves temp files alone rather than risking a live upload.
		if err := unix.Flock(fd, unix.LOCK_EX|unix.LOCK_NB); err != nil && !errors.Is(err, unix.EOPNOTSUPP) && !errors.Is(err, unix.ENOSYS) {
			_ = f.Close()
			_ = unix.Unlinkat(int(dir.Fd()), name, 0)
			return nil, "", err
		}
		return f, name, nil
	}
	return nil, "", errors.New("fabric/object: could not allocate a unique staging name")
}

func openRegularAt(dir *os.File, name string) (*os.File, os.FileInfo, error) {
	fd, err := unix.Openat(int(dir.Fd()), name, unix.O_RDONLY|unix.O_CLOEXEC|unix.O_NOFOLLOW, 0)
	if err != nil {
		return nil, nil, err
	}
	f := os.NewFile(uintptr(fd), filepath.Join(dir.Name(), name))
	info, err := f.Stat()
	if err != nil || !info.Mode().IsRegular() {
		_ = f.Close()
		if err != nil {
			return nil, nil, err
		}
		return nil, nil, fmt.Errorf("fabric/object: %s is not a regular object file", name)
	}
	return f, info, nil
}

// statAtNoFollow deliberately opens with O_PATH: opening a FIFO while checking
// a poisoned cache would otherwise block the caller. It returns metadata for
// the object itself rather than following a symlink.
func statAtNoFollow(dir *os.File, name string) (os.FileInfo, error) {
	fd, err := unix.Openat(int(dir.Fd()), name, unix.O_PATH|unix.O_CLOEXEC|unix.O_NOFOLLOW, 0)
	if err != nil {
		return nil, err
	}
	f := os.NewFile(uintptr(fd), filepath.Join(dir.Name(), name))
	defer f.Close()
	return f.Stat()
}

func renameAt(src *os.File, srcName string, dst *os.File, dstName string) error {
	return unix.Renameat(int(src.Fd()), srcName, int(dst.Fd()), dstName)
}

func removeAt(dir *os.File, name string) error {
	return unix.Unlinkat(int(dir.Fd()), name, 0)
}

func syncDirFile(dir *os.File) error { return dir.Sync() }

func listDir(dir *os.File) ([]os.DirEntry, error) {
	// dup(2) shares a directory's seek offset. Openat(".") instead gives this
	// scan its own file description, so Open's temp cleanup cannot leave later
	// Hashes/Prune scans permanently positioned at EOF.
	fd, err := unix.Openat(int(dir.Fd()), ".", unix.O_RDONLY|unix.O_DIRECTORY|unix.O_CLOEXEC|unix.O_NOFOLLOW, 0)
	if err != nil {
		return nil, err
	}
	copy := os.NewFile(uintptr(fd), dir.Name())
	defer copy.Close()
	return copy.ReadDir(-1)
}

func cleanPutTemps(dir *os.File) error {
	entries, err := listDir(dir)
	if err != nil {
		return err
	}
	removed := false
	for _, entry := range entries {
		name := entry.Name()
		if !isPutTempName(name) {
			continue
		}
		before, err := statAtNoFollow(dir, name)
		if err != nil || !before.Mode().IsRegular() {
			continue
		}
		fd, err := unix.Openat(int(dir.Fd()), name, unix.O_RDWR|unix.O_CLOEXEC|unix.O_NOFOLLOW, 0)
		if err != nil {
			continue
		}
		f := os.NewFile(uintptr(fd), filepath.Join(dir.Name(), name))
		lockErr := unix.Flock(fd, unix.LOCK_EX|unix.LOCK_NB)
		if lockErr != nil {
			_ = f.Close()
			// A busy file is a live Put. Unsupported locks fail closed so an
			// Open never deletes another process's staging file.
			continue
		}
		opened, statErr := f.Stat()
		current, currentErr := statAtNoFollow(dir, name)
		if statErr == nil && currentErr == nil && opened.Mode().IsRegular() && os.SameFile(before, opened) && os.SameFile(opened, current) {
			if err := removeAt(dir, name); err == nil || errors.Is(err, fs.ErrNotExist) {
				removed = removed || err == nil
			}
		}
		_ = f.Close()
	}
	if removed {
		return syncDirFile(dir)
	}
	return nil
}
