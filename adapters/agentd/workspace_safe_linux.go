//go:build linux

package agentd

// This file is deliberately fd-relative.  The workspace is supplied to tools
// as a pathname, but the durable mirror must never trust a pathname after a
// directory walk: a tool (or another local principal) can otherwise replace a
// checked component with a symlink before the subsequent ReadFile/Rename.

import (
	"bytes"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"unsafe"

	"github.com/phenomenon0/fabric/object"
	unix "syscall"
)

type secureWorkspace struct {
	root string // only passed to the agent runtime; durable I/O uses fd.
	fd   int
}

const atRemovedir = 0x200 // Linux AT_REMOVEDIR; syscall.Unlinkat lacks flags.

func unlinkAt(parent int, name string, flags int) error {
	if flags == 0 {
		return unix.Unlinkat(parent, name)
	}
	p, err := unix.BytePtrFromString(name)
	if err != nil {
		return err
	}
	_, _, errno := unix.Syscall6(unix.SYS_UNLINKAT, uintptr(parent), uintptr(unsafe.Pointer(p)), uintptr(flags), 0, 0, 0)
	if errno != 0 {
		return errno
	}
	return nil
}

// taskWorkspaceRoot gives each run a private, deterministic child.  The hash
// is a filesystem-safe mapping rather than trusting a task id as a path.
func taskWorkspaceRoot(base, taskID string) (string, error) {
	if base == "" {
		return "", errors.New("workspace root is empty")
	}
	abs, err := filepath.Abs(base)
	if err != nil {
		return "", err
	}
	if strings.IndexByte(taskID, 0) >= 0 || taskID == "" {
		return "", errors.New("invalid task id for workspace")
	}
	// The task id is protocol input. SHA-256 is stable and makes the child a
	// simple fixed-width filename on every platform.
	sum := sha256Bytes(taskID)
	return filepath.Join(abs, ".fabric-agentd", sum), nil
}

// sha256Bytes stays here to keep the pathname mapping visually distinct from
// object addresses (which carry a multihash prefix).
func sha256Bytes(s string) string {
	// crypto/sha256 is kept out of the API surface; this is not a secret.
	h := sha256.Sum256([]byte(s))
	return hex.EncodeToString(h[:])
}

// workspaceGateAvailable is the registration-time platform check: agent.run is
// advertised only where the fd-relative durable workspace gate exists, so an
// unsupported platform refuses registration instead of advertising a
// capability whose every attempt fails at run time (grand-plan Phase 3:
// agent.run stays unadvertised without verified workspace safety).
func workspaceGateAvailable() error { return nil }

func openSecureWorkspace(root string) (*secureWorkspace, error) {
	// root is base/.fabric-agentd/<hash>, created by taskWorkspaceRoot.
	base := filepath.Dir(filepath.Dir(root))
	if err := os.MkdirAll(base, 0o700); err != nil {
		return nil, fmt.Errorf("create workspace base: %w", err)
	}
	baseFD, err := unix.Open(base, unix.O_RDONLY|unix.O_DIRECTORY|unix.O_CLOEXEC|unix.O_NOFOLLOW, 0)
	if err != nil {
		return nil, fmt.Errorf("open workspace base: %w", err)
	}
	defer unix.Close(baseFD)
	agentFD, err := mkdirOpenAt(baseFD, ".fabric-agentd")
	if err != nil {
		return nil, err
	}
	defer unix.Close(agentFD)
	taskFD, err := mkdirOpenAt(agentFD, filepath.Base(root))
	if err != nil {
		return nil, err
	}
	return &secureWorkspace{root: root, fd: taskFD}, nil
}

func (w *secureWorkspace) close() error {
	if w == nil || w.fd < 0 {
		return nil
	}
	err := unix.Close(w.fd)
	w.fd = -1
	return err
}

func mkdirOpenAt(parent int, name string) (int, error) {
	if err := unix.Mkdirat(parent, name, 0o700); err != nil && !errors.Is(err, unix.EEXIST) {
		return -1, err
	}
	fd, err := unix.Openat(parent, name, unix.O_RDONLY|unix.O_DIRECTORY|unix.O_CLOEXEC|unix.O_NOFOLLOW, 0)
	if err != nil {
		return -1, err
	}
	return fd, nil
}

func secureParts(rel string) ([]string, error) {
	if rel == "" || strings.IndexByte(rel, 0) >= 0 || filepath.IsAbs(rel) {
		return nil, fmt.Errorf("unsafe workspace path %q", rel)
	}
	clean := filepath.ToSlash(filepath.Clean(filepath.FromSlash(rel)))
	if clean == "." || clean == ".." || strings.HasPrefix(clean, "../") {
		return nil, fmt.Errorf("workspace path escapes root: %q", rel)
	}
	parts := strings.Split(clean, "/")
	for _, p := range parts {
		if p == "" || p == "." || p == ".." {
			return nil, fmt.Errorf("unsafe workspace path %q", rel)
		}
	}
	return parts, nil
}

func dupDir(fd int) (*os.File, error) {
	// dup(2) shares the open file description and therefore the directory
	// offset. A completed ReadDir on the duplicate would make the next walk of
	// the pinned workspace appear empty. openat(".") creates an independent
	// description while staying relative to the already-verified directory.
	d, err := unix.Openat(fd, ".", unix.O_RDONLY|unix.O_DIRECTORY|unix.O_CLOEXEC|unix.O_NOFOLLOW, 0)
	if err != nil {
		return nil, err
	}
	return os.NewFile(uintptr(d), "workspace-dir"), nil
}

func readDirAt(fd int) ([]os.DirEntry, error) {
	f, err := dupDir(fd)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	entries, err := f.ReadDir(maxWorkspaceEntries + 1)
	if err != nil && !errors.Is(err, io.EOF) {
		return nil, err
	}
	if len(entries) > maxWorkspaceEntries {
		return nil, fmt.Errorf("workspace directory has more than %d entries", maxWorkspaceEntries)
	}
	return entries, nil
}

type workspaceFile struct {
	manifestFile
}

func (w *secureWorkspace) walk() (map[string]workspaceFile, error) {
	out := make(map[string]workspaceFile)
	var total uint64
	entries := 0
	if err := walkWorkspaceDir(w.fd, "", 0, out, &entries, &total); err != nil {
		return nil, err
	}
	return out, nil
}

func walkWorkspaceDir(fd int, prefix string, depth int, out map[string]workspaceFile, entryCount *int, total *uint64) error {
	if depth > maxWorkspaceDepth {
		return fmt.Errorf("workspace exceeds maximum depth %d", maxWorkspaceDepth)
	}
	entries, err := readDirAt(fd)
	if err != nil {
		return err
	}
	for _, entry := range entries {
		(*entryCount)++
		if *entryCount > maxWorkspaceEntries {
			return fmt.Errorf("workspace has more than %d entries", maxWorkspaceEntries)
		}
		name := entry.Name()
		if prefix == "" && (name == ".agentscope" || name == ".git") && entry.IsDir() {
			continue
		}
		if entry.Type()&fs.ModeSymlink != 0 {
			continue
		}
		child, err := unix.Openat(fd, name, unix.O_RDONLY|unix.O_CLOEXEC|unix.O_NOFOLLOW|unix.O_NONBLOCK, 0)
		if errors.Is(err, unix.ELOOP) || errors.Is(err, unix.ENOENT) {
			// A symlink swap or deletion is not a file to mirror.  Crucially, it
			// is never followed into another run's root (or outside it).
			continue
		}
		if err != nil {
			return err
		}
		var st unix.Stat_t
		err = unix.Fstat(child, &st)
		if err != nil {
			unix.Close(child)
			return err
		}
		rel := name
		if prefix != "" {
			rel = prefix + "/" + name
		}
		if len(rel) > maxWorkspacePathBytes {
			unix.Close(child)
			return fmt.Errorf("workspace path exceeds %d bytes", maxWorkspacePathBytes)
		}
		switch st.Mode & unix.S_IFMT {
		case unix.S_IFDIR:
			err = walkWorkspaceDir(child, rel, depth+1, out, entryCount, total)
			unix.Close(child)
			if err != nil {
				return err
			}
		case unix.S_IFREG:
			if len(out) >= maxWorkspaceFiles {
				unix.Close(child)
				return fmt.Errorf("workspace has more than %d files", maxWorkspaceFiles)
			}
			if st.Size < 0 || uint64(st.Size) > maxWorkspaceFileBytes {
				unix.Close(child)
				return fmt.Errorf("workspace file %q is %d bytes (max %d)", rel, st.Size, maxWorkspaceFileBytes)
			}
			size := uint64(st.Size)
			if size > maxWorkspaceBytes-*total {
				unix.Close(child)
				return fmt.Errorf("workspace exceeds %d aggregate bytes", maxWorkspaceBytes)
			}
			f := os.NewFile(uintptr(child), "workspace-file")
			addr, n, rerr := addressReader(io.LimitReader(f, int64(size)+1))
			cerr := f.Close()
			if rerr != nil {
				return rerr
			}
			if cerr != nil {
				return cerr
			}
			if n != size {
				return fmt.Errorf("workspace file %q changed size while hashing (%d != %d)", rel, n, size)
			}
			*total += size
			out[rel] = workspaceFile{manifestFile: manifestFile{
				Addr: addr, Mode: uint32(st.Mode & 0o777), Size: size,
			}}
		default:
			unix.Close(child)
		}
	}
	return nil
}

// openRegular reopens a path relative to the pinned workspace descriptor. It
// never follows symlinks and verifies that the inode still has the size seen
// by walk before its bytes are handed to the object store.
func (w *secureWorkspace) openRegular(rel string, size uint64) (*os.File, error) {
	parts, err := secureParts(rel)
	if err != nil {
		return nil, err
	}
	parent, err := unix.Dup(w.fd)
	if err != nil {
		return nil, err
	}
	for _, part := range parts[:len(parts)-1] {
		next, openErr := unix.Openat(parent, part, unix.O_RDONLY|unix.O_DIRECTORY|unix.O_CLOEXEC|unix.O_NOFOLLOW, 0)
		unix.Close(parent)
		if openErr != nil {
			return nil, openErr
		}
		parent = next
	}
	child, err := unix.Openat(parent, parts[len(parts)-1], unix.O_RDONLY|unix.O_CLOEXEC|unix.O_NOFOLLOW|unix.O_NONBLOCK, 0)
	unix.Close(parent)
	if err != nil {
		return nil, err
	}
	var st unix.Stat_t
	if err := unix.Fstat(child, &st); err != nil {
		unix.Close(child)
		return nil, err
	}
	if st.Mode&unix.S_IFMT != unix.S_IFREG || st.Size < 0 || uint64(st.Size) != size {
		unix.Close(child)
		return nil, fmt.Errorf("workspace file %q changed before upload", rel)
	}
	return os.NewFile(uintptr(child), "workspace-file"), nil
}

func (w *secureWorkspace) writeAtomic(rel string, b []byte, mode uint32) error {
	return w.writeAtomicFrom(rel, bytes.NewReader(b), uint64(len(b)), mode, object.Address(b))
}

// writeAtomicFrom streams a bounded object into an unpublished temporary file,
// verifies both its exact size and content address, and only then renames it
// into the workspace. This keeps materialization memory constant in file size.
func (w *secureWorkspace) writeAtomicFrom(rel string, r io.Reader, size uint64, mode uint32, wantAddr string) error {
	if size > maxWorkspaceFileBytes {
		return fmt.Errorf("workspace file %q is %d bytes (max %d)", rel, size, maxWorkspaceFileBytes)
	}
	parts, err := secureParts(rel)
	if err != nil {
		return err
	}
	parent, err := unix.Dup(w.fd)
	if err != nil {
		return err
	}
	for _, part := range parts[:len(parts)-1] {
		next, err := ensureDirAt(parent, part)
		if err != nil {
			unix.Close(parent)
			return fmt.Errorf("open parent %q: %w", part, err)
		}
		unix.Close(parent)
		parent = next
	}
	// Install the close only after traversal. Deferring Close(parent) before
	// mutating parent captures the first fd number; once that number is reused,
	// the deferred close can close an unrelated descriptor and leak the final
	// parent instead.
	defer unix.Close(parent)
	// A stale directory cannot be atomically renamed over by a file. It is a
	// conflict only when this manifest has a file at this exact path (prefix
	// collisions are rejected by validateManifest), so remove it fd-relative
	// before publishing the replacement file.
	if err := removeLeafDirAt(parent, parts[len(parts)-1]); err != nil {
		return err
	}
	tmpName, err := randomTempName()
	if err != nil {
		return err
	}
	tfd, err := unix.Openat(parent, tmpName, unix.O_WRONLY|unix.O_CREAT|unix.O_EXCL|unix.O_CLOEXEC|unix.O_NOFOLLOW, 0o600)
	if err != nil {
		return err
	}
	tmp := os.NewFile(uintptr(tfd), "workspace-temp")
	removeTemp := true
	defer func() {
		if removeTemp {
			_ = unlinkAt(parent, tmpName, 0)
		}
	}()
	h := sha256.New()
	n, err := io.Copy(io.MultiWriter(tmp, h), io.LimitReader(r, int64(size)+1))
	if err != nil {
		tmp.Close()
		return err
	}
	if uint64(n) != size {
		tmp.Close()
		return fmt.Errorf("workspace file %q is %d bytes, manifest says %d", rel, n, size)
	}
	gotAddr := "1220" + hex.EncodeToString(h.Sum(nil))
	if gotAddr != wantAddr {
		tmp.Close()
		return fmt.Errorf("workspace file %q hashes to %s, manifest says %s", rel, gotAddr, wantAddr)
	}
	if err := tmp.Chmod(fs.FileMode(mode & 0o777)); err != nil {
		tmp.Close()
		return err
	}
	if err := tmp.Sync(); err != nil {
		tmp.Close()
		return err
	}
	if err := tmp.Close(); err != nil {
		return err
	}
	if err := unix.Renameat(parent, tmpName, parent, parts[len(parts)-1]); err != nil {
		return err
	}
	removeTemp = false
	return unix.Fsync(parent)
}

func addressReader(r io.Reader) (string, uint64, error) {
	h := sha256.New()
	n, err := io.Copy(h, r)
	if err != nil {
		return "", 0, err
	}
	return "1220" + hex.EncodeToString(h.Sum(nil)), uint64(n), nil
}

func ensureDirAt(parent int, name string) (int, error) {
	fd, err := mkdirOpenAt(parent, name)
	if err == nil {
		return fd, nil
	}
	if !errors.Is(err, unix.ENOTDIR) && !errors.Is(err, unix.ELOOP) {
		return -1, err
	}
	// A prior workspace generation left a file (or symlink) where the new
	// manifest needs a directory. unlinkat acts on the entry itself, never its
	// symlink target.
	if err := unlinkAt(parent, name, 0); err != nil && !errors.Is(err, unix.ENOENT) {
		return -1, err
	}
	return mkdirOpenAt(parent, name)
}

func removeLeafDirAt(parent int, name string) error {
	fd, err := unix.Openat(parent, name, unix.O_RDONLY|unix.O_DIRECTORY|unix.O_CLOEXEC|unix.O_NOFOLLOW, 0)
	if errors.Is(err, unix.ENOENT) || errors.Is(err, unix.ENOTDIR) || errors.Is(err, unix.ELOOP) {
		return nil
	}
	if err != nil {
		return err
	}
	entries := 0
	err = removeDirContents(fd, 0, &entries)
	unix.Close(fd)
	if err != nil {
		return err
	}
	if err := unlinkAt(parent, name, atRemovedir); err != nil && !errors.Is(err, unix.ENOENT) {
		return err
	}
	return nil
}

func removeDirContents(fd int, depth int, entryCount *int) error {
	if depth > maxWorkspaceDepth {
		return fmt.Errorf("workspace exceeds maximum depth %d", maxWorkspaceDepth)
	}
	entries, err := readDirAt(fd)
	if err != nil {
		return err
	}
	for _, entry := range entries {
		(*entryCount)++
		if *entryCount > maxWorkspaceEntries {
			return fmt.Errorf("workspace has more than %d entries", maxWorkspaceEntries)
		}
		name := entry.Name()
		child, err := unix.Openat(fd, name, unix.O_RDONLY|unix.O_DIRECTORY|unix.O_CLOEXEC|unix.O_NOFOLLOW, 0)
		if err == nil {
			err = removeDirContents(child, depth+1, entryCount)
			unix.Close(child)
			if err != nil {
				return err
			}
			if err := unlinkAt(fd, name, atRemovedir); err != nil && !errors.Is(err, unix.ENOENT) {
				return err
			}
			continue
		}
		if !errors.Is(err, unix.ENOTDIR) && !errors.Is(err, unix.ELOOP) && !errors.Is(err, unix.ENOENT) {
			return err
		}
		if err := unlinkAt(fd, name, 0); err != nil && !errors.Is(err, unix.ENOENT) {
			return err
		}
	}
	return nil
}

func randomTempName() (string, error) {
	var b [12]byte
	if _, err := rand.Read(b[:]); err != nil {
		return "", err
	}
	return ".materialize-" + hex.EncodeToString(b[:]), nil
}

// reconcile removes files absent from the latest manifest.  It is intentionally
// called only after every desired file was verified and written, so a transient
// object-store failure cannot turn a resume into an empty workspace.
func (w *secureWorkspace) reconcile(desired map[string]manifestFile) error {
	entries := 0
	return reconcileWorkspaceDir(w.fd, "", 0, &entries, desired)
}

func reconcileWorkspaceDir(fd int, prefix string, depth int, entryCount *int, desired map[string]manifestFile) error {
	if depth > maxWorkspaceDepth {
		return fmt.Errorf("workspace exceeds maximum depth %d", maxWorkspaceDepth)
	}
	entries, err := readDirAt(fd)
	if err != nil {
		return err
	}
	for _, entry := range entries {
		(*entryCount)++
		if *entryCount > maxWorkspaceEntries {
			return fmt.Errorf("workspace has more than %d entries", maxWorkspaceEntries)
		}
		name := entry.Name()
		if prefix == "" && (name == ".agentscope" || name == ".git") && entry.IsDir() {
			continue
		}
		rel := name
		if prefix != "" {
			rel = prefix + "/" + name
		}
		child, err := unix.Openat(fd, name, unix.O_RDONLY|unix.O_DIRECTORY|unix.O_CLOEXEC|unix.O_NOFOLLOW, 0)
		if err == nil {
			err = reconcileWorkspaceDir(child, rel, depth+1, entryCount, desired)
			unix.Close(child)
			if err != nil {
				return err
			}
			if !hasDescendant(desired, rel) {
				// It is now empty after recursive reconciliation.  Removal is
				// relative to the open parent, so a swap cannot escape root.
				if err := unlinkAt(fd, name, atRemovedir); err != nil && !errors.Is(err, unix.ENOTEMPTY) && !errors.Is(err, unix.ENOENT) {
					return err
				}
			}
			continue
		}
		if !errors.Is(err, unix.ENOTDIR) && !errors.Is(err, unix.ELOOP) && !errors.Is(err, unix.ENOENT) {
			return err
		}
		if _, keep := desired[rel]; !keep {
			// unlinkat removes a symlink itself; it never traverses it.
			if err := unlinkAt(fd, name, 0); err != nil && !errors.Is(err, unix.ENOENT) {
				return err
			}
		}
	}
	return nil
}

func hasDescendant(files map[string]manifestFile, dir string) bool {
	prefix := dir + "/"
	for p := range files {
		if strings.HasPrefix(p, prefix) {
			return true
		}
	}
	return false
}

func sortedManifestPaths(files map[string]manifestFile) []string {
	paths := make([]string, 0, len(files))
	for p := range files {
		paths = append(paths, p)
	}
	sort.Strings(paths)
	return paths
}
