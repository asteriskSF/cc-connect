package matrix

import (
	"errors"
	"os"
	"path/filepath"
	"runtime"
	"testing"
)

// stubSyncDir replaces the folder-sync step for one test and restores it after.
func stubSyncDir(t *testing.T, fn func(dir string) error) {
	t.Helper()
	orig := syncDir
	syncDir = fn
	t.Cleanup(func() { syncDir = orig })
}

// #8: writeFileAtomic syncs the file's folder after the rename, so a power
// loss can't bring back the previous file, and returns that sync's error.
func TestWriteFileAtomicSyncsFolder(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "record.json")
	if err := os.WriteFile(path, []byte("old"), 0o600); err != nil {
		t.Fatal(err)
	}

	var calls []string
	var seenAtSync string
	stubSyncDir(t, func(d string) error {
		calls = append(calls, d)
		b, err := os.ReadFile(path)
		if err != nil {
			t.Errorf("reading the file at the folder sync: %v", err)
		}
		seenAtSync = string(b)
		return nil
	})

	if err := writeFileAtomic(path, []byte("new")); err != nil {
		t.Fatalf("writeFileAtomic: %v", err)
	}
	if len(calls) != 1 || calls[0] != dir {
		t.Fatalf("folder sync calls = %q, want exactly [%q]", calls, dir)
	}
	if seenAtSync != "new" {
		t.Fatalf("file at the folder sync = %q, want %q (the sync must follow the rename)", seenAtSync, "new")
	}

	boom := errors.New("folder sync failed")
	stubSyncDir(t, func(string) error { return boom })
	if err := writeFileAtomic(path, []byte("newer")); !errors.Is(err, boom) {
		t.Fatalf("writeFileAtomic error = %v, want the folder sync's error", err)
	}
	leftovers, err := filepath.Glob(filepath.Join(dir, "record.json.tmp-*"))
	if err != nil {
		t.Fatal(err)
	}
	if len(leftovers) != 0 {
		t.Fatalf("temporary files left behind: %q", leftovers)
	}
}

// The real folder sync works on a local folder (and is a no-op on Windows).
func TestSyncDirOnRealFolder(t *testing.T) {
	if err := syncDir(t.TempDir()); err != nil {
		t.Fatalf("syncDir on a temp folder (%s): %v", runtime.GOOS, err)
	}
}
