//go:build !linux

package agentd

// Descriptor-relative no-follow operations are the security boundary for the
// durable workspace mirror. Fail closed on platforms where this adapter has no
// equivalent implementation instead of silently falling back to pathname I/O.

import (
	"errors"
	"io"
	"os"
	"sort"
)

type secureWorkspace struct{ root string }

type workspaceFile struct {
	manifestFile
}

func taskWorkspaceRoot(_, _ string) (string, error) {
	return "", errors.New("agentd durable workspace gate requires linux fd-relative operations")
}

// workspaceGateAvailable is the registration-time platform check: agent.run is
// advertised only where the fd-relative durable workspace gate exists, so an
// unsupported platform refuses registration instead of advertising a
// capability whose every attempt fails at run time (grand-plan Phase 3:
// agent.run stays unadvertised without verified workspace safety).
func workspaceGateAvailable() error {
	return errors.New("agentd durable workspace gate requires linux fd-relative operations; agent.run is not advertised on this platform")
}

func openSecureWorkspace(string) (*secureWorkspace, error) {
	return nil, errors.New("agentd durable workspace gate requires linux fd-relative operations")
}

func (w *secureWorkspace) close() error { return nil }

func (w *secureWorkspace) walk() (map[string]workspaceFile, error) {
	return nil, errors.New("agentd durable workspace gate requires linux fd-relative operations")
}

func (w *secureWorkspace) openRegular(string, uint64) (*os.File, error) {
	return nil, errors.New("agentd durable workspace gate requires linux fd-relative operations")
}

func (w *secureWorkspace) writeAtomic(string, []byte, uint32) error {
	return errors.New("agentd durable workspace gate requires linux fd-relative operations")
}

func (w *secureWorkspace) writeAtomicFrom(string, io.Reader, uint64, uint32, string) error {
	return errors.New("agentd durable workspace gate requires linux fd-relative operations")
}

func (w *secureWorkspace) reconcile(map[string]manifestFile) error {
	return errors.New("agentd durable workspace gate requires linux fd-relative operations")
}

func secureParts(string) ([]string, error) {
	return nil, errors.New("agentd durable workspace gate requires linux fd-relative operations")
}

func sortedManifestPaths(files map[string]manifestFile) []string {
	paths := make([]string, 0, len(files))
	for path := range files {
		paths = append(paths, path)
	}
	sort.Strings(paths)
	return paths
}
