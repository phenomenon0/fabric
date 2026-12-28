//go:build !linux

package object

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
)

// These platforms retain the checked-path fallback. Linux uses the descriptor
// implementation in fs_linux.go; keeping the fallback separate preserves the
// package's portable API without pretending every target has openat(2).
func openDirNoFollow(path string) (*os.File, error) {
	before, err := os.Lstat(path)
	if err != nil {
		return nil, err
	}
	if before.Mode()&os.ModeSymlink != 0 {
		return nil, fmt.Errorf("fabric/object: %s is a symlink", path)
	}
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	opened, err := f.Stat()
	if err != nil || !os.SameFile(before, opened) {
		_ = f.Close()
		if err != nil {
			return nil, err
		}
		return nil, fmt.Errorf("fabric/object: %s changed while it was opened", path)
	}
	return f, nil
}

func openDirAt(parent *os.File, name string) (*os.File, error) {
	return openDirNoFollow(filepath.Join(parent.Name(), name))
}

func ensurePrivateDirAt(parent *os.File, name string) (*os.File, error) {
	path := filepath.Join(parent.Name(), name)
	if err := os.Mkdir(path, 0o700); err != nil && !errors.Is(err, os.ErrExist) {
		return nil, err
	}
	dir, err := openDirNoFollow(path)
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
	}
	return dir, nil
}

func createTempAt(dir *os.File, prefix string) (*os.File, string, error) {
	f, err := os.CreateTemp(dir.Name(), prefix+"*")
	if err != nil {
		return nil, "", err
	}
	return f, filepath.Base(f.Name()), nil
}

func openRegularAt(dir *os.File, name string) (*os.File, os.FileInfo, error) {
	path := filepath.Join(dir.Name(), name)
	before, err := os.Lstat(path)
	if err != nil {
		return nil, nil, err
	}
	if !before.Mode().IsRegular() {
		return nil, nil, fmt.Errorf("fabric/object: %s is not a regular object file", name)
	}
	f, err := os.Open(path)
	if err != nil {
		return nil, nil, err
	}
	opened, err := f.Stat()
	if err != nil || !opened.Mode().IsRegular() || !os.SameFile(before, opened) {
		_ = f.Close()
		if err != nil {
			return nil, nil, err
		}
		return nil, nil, fmt.Errorf("fabric/object: %s changed while it was opened", name)
	}
	return f, opened, nil
}

func statAtNoFollow(dir *os.File, name string) (os.FileInfo, error) {
	return os.Lstat(filepath.Join(dir.Name(), name))
}

func renameAt(src *os.File, srcName string, dst *os.File, dstName string) error {
	return os.Rename(filepath.Join(src.Name(), srcName), filepath.Join(dst.Name(), dstName))
}

func removeAt(dir *os.File, name string) error {
	return os.Remove(filepath.Join(dir.Name(), name))
}

func syncDirFile(dir *os.File) error { return dir.Sync() }

func listDir(dir *os.File) ([]os.DirEntry, error) {
	return os.ReadDir(dir.Name())
}

// Without an advisory-lock primitive shared by all supported non-Linux
// targets, retain files whose writer cannot be proven gone. Linux performs the
// actual safe orphan reclamation; this fallback deliberately favors a bounded
// leak over deleting a live upload.
func cleanPutTemps(*os.File) error { return nil }
