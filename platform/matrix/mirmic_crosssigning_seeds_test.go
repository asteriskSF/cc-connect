package matrix

import (
	"bytes"
	"errors"
	"os"
	"path/filepath"
	"runtime"
	"sort"
	"strings"
	"testing"
	"time"

	"maunium.net/go/mautrix/id"
)

const (
	seedsBotA   = id.UserID("@bot-a:example.org")
	seedsBotB   = id.UserID("@bot-b:example.org")
	seedsDevice = id.DeviceID("CCCONNECT")
)

// fakeSeedsOps stands in for the OlmMachine: tryLoad accepts only own, and
// generate returns fresh. It counts the calls.
type fakeSeedsOps struct {
	t         *testing.T
	own       []byte
	fresh     []byte
	loads     int
	generates int
}

func (f *fakeSeedsOps) ops() seedsOps {
	return seedsOps{
		tryLoad: func(data []byte) error {
			f.loads++
			if bytes.Equal(data, f.own) {
				return nil
			}
			return errors.New("seeds don't sign this device")
		},
		generate: func() ([]byte, error) {
			f.generates++
			if f.fresh == nil {
				f.t.Fatal("generate called, but the saved seeds should have loaded")
			}
			return f.fresh, nil
		},
	}
}

type fileState struct {
	data    []byte
	mode    os.FileMode
	modTime time.Time
}

func writeSeedsFile(t *testing.T, path string, data []byte) {
	t.Helper()
	if err := os.WriteFile(path, data, 0o600); err != nil {
		t.Fatal(err)
	}
	// An old timestamp, so a rewrite with the same bytes would still show.
	old := time.Now().Add(-time.Hour).Truncate(time.Second)
	if err := os.Chtimes(path, old, old); err != nil {
		t.Fatal(err)
	}
}

func statSeedsFile(t *testing.T, path string) fileState {
	t.Helper()
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read %s: %v", filepath.Base(path), err)
	}
	fi, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	return fileState{data: data, mode: fi.Mode().Perm(), modTime: fi.ModTime()}
}

func assertMode0600(t *testing.T, path string) {
	t.Helper()
	if runtime.GOOS == "windows" {
		return // Windows has no Unix permission bits.
	}
	if got := statSeedsFile(t, path).mode; got != 0o600 {
		t.Errorf("%s mode = %o, want 600", filepath.Base(path), got)
	}
}

func dirNames(t *testing.T, dir string) []string {
	t.Helper()
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	var names []string
	for _, e := range entries {
		names = append(names, e.Name())
	}
	sort.Strings(names)
	return names
}

// #18: two bots with the same device ID and home folder get two seeds files,
// whose names are safe on Linux, macOS and Windows.
func TestCrossSigningSeedsFileIsPerBot(t *testing.T) {
	dir := t.TempDir()
	a := crossSigningSeedsFile(dir, seedsBotA, seedsDevice)
	b := crossSigningSeedsFile(dir, seedsBotB, seedsDevice)
	if a == b {
		t.Fatalf("both bots got seeds file %s", a)
	}
	legacy := legacyCrossSigningSeedsFile(dir, seedsDevice)
	for _, p := range []string{a, b} {
		if p == legacy {
			t.Errorf("seeds file %s is the legacy device-ID-only name", p)
		}
		if filepath.Dir(p) != dir {
			t.Errorf("seeds file %s is not in %s", p, dir)
		}
		name := strings.TrimPrefix(p, dir+string(filepath.Separator))
		if strings.ContainsAny(name, `/\:`) {
			t.Errorf("seeds file name %q holds a path separator or colon", name)
		}
	}

	// User IDs differing only in case stay apart on a case-insensitive filesystem.
	upper := crossSigningSeedsFile(dir, "@Bot-A:example.org", seedsDevice)
	if strings.EqualFold(upper, a) {
		t.Errorf("user IDs differing in case share seeds file %s", a)
	}

	// A long user ID still gives a name under 255 bytes, distinct per user.
	long := id.UserID("@" + strings.Repeat("b", 240) + ":example.org")
	longer := id.UserID("@" + strings.Repeat("b", 241) + ":example.org")
	lp := crossSigningSeedsFile(dir, long, seedsDevice)
	if n := len(filepath.Base(lp)); n > 255 {
		t.Errorf("seeds file name for a long user ID is %d bytes, want at most 255", n)
	}
	if lp == crossSigningSeedsFile(dir, longer, seedsDevice) {
		t.Errorf("two long user IDs share seeds file %s", lp)
	}
}

// #18: an old device-ID-only file with this bot's seeds is loaded, moved to
// the bot's own name with mode 0600, and removed.
func TestSetupCrossSigningSeedsMigratesOwnLegacyFile(t *testing.T) {
	dir := t.TempDir()
	path := crossSigningSeedsFile(dir, seedsBotA, seedsDevice)
	legacy := legacyCrossSigningSeedsFile(dir, seedsDevice)
	own := []byte(`{"master_key":"seed-of-bot-a"}`)
	writeSeedsFile(t, legacy, own)
	// A wider mode on the old file, so the check below proves the new file is 0600.
	if err := os.Chmod(legacy, 0o644); err != nil {
		t.Fatal(err)
	}

	f := &fakeSeedsOps{t: t, own: own}
	generated, err := setupCrossSigningSeeds(path, legacy, f.ops())
	if err != nil {
		t.Fatal(err)
	}
	if generated || f.generates != 0 {
		t.Errorf("generated = %v (%d calls), want the legacy seeds loaded", generated, f.generates)
	}
	if got := statSeedsFile(t, path).data; !bytes.Equal(got, own) {
		t.Errorf("per-bot file holds %q, want the legacy seeds", got)
	}
	assertMode0600(t, path)
	if _, err := os.Stat(legacy); !errors.Is(err, os.ErrNotExist) {
		t.Errorf("legacy file still there after the move (stat error %v)", err)
	}
	if names := dirNames(t, dir); len(names) != 1 || names[0] != filepath.Base(path) {
		t.Errorf("folder holds %v, want only %s", names, filepath.Base(path))
	}
}

// #18: an old device-ID-only file with another bot's seeds is left as it is;
// this bot generates new seeds under its own name.
func TestSetupCrossSigningSeedsLeavesOtherBotsLegacyFile(t *testing.T) {
	dir := t.TempDir()
	path := crossSigningSeedsFile(dir, seedsBotA, seedsDevice)
	legacy := legacyCrossSigningSeedsFile(dir, seedsDevice)
	writeSeedsFile(t, legacy, []byte(`{"master_key":"seed-of-bot-b"}`))
	before := statSeedsFile(t, legacy)

	fresh := []byte(`{"master_key":"new-seed-of-bot-a"}`)
	f := &fakeSeedsOps{t: t, own: fresh, fresh: fresh}
	generated, err := setupCrossSigningSeeds(path, legacy, f.ops())
	if err != nil {
		t.Fatal(err)
	}
	if !generated || f.generates != 1 {
		t.Errorf("generated = %v (%d calls), want new seeds once", generated, f.generates)
	}
	if got := statSeedsFile(t, path).data; !bytes.Equal(got, fresh) {
		t.Errorf("per-bot file holds %q, want the new seeds", got)
	}
	assertMode0600(t, path)
	after := statSeedsFile(t, legacy)
	if !bytes.Equal(after.data, before.data) || after.mode != before.mode || !after.modTime.Equal(before.modTime) {
		t.Errorf("legacy file changed: before %+v, after %+v", before, after)
	}
}

// #18: a per-bot file whose seeds don't match is replaced, and no other file
// in the folder is touched, the legacy file and another bot's file included.
func TestSetupCrossSigningSeedsReplacesOnlyOwnFile(t *testing.T) {
	dir := t.TempDir()
	path := crossSigningSeedsFile(dir, seedsBotA, seedsDevice)
	legacy := legacyCrossSigningSeedsFile(dir, seedsDevice)
	other := crossSigningSeedsFile(dir, seedsBotB, seedsDevice)
	unrelated := filepath.Join(dir, "config.toml")
	writeSeedsFile(t, path, []byte(`{"master_key":"stale-seed-of-bot-a"}`))
	writeSeedsFile(t, legacy, []byte(`{"master_key":"legacy-seed"}`))
	writeSeedsFile(t, other, []byte(`{"master_key":"seed-of-bot-b"}`))
	writeSeedsFile(t, unrelated, []byte("x = 1\n"))
	namesBefore := dirNames(t, dir)
	before := map[string]fileState{}
	for _, p := range []string{legacy, other, unrelated} {
		before[p] = statSeedsFile(t, p)
	}

	fresh := []byte(`{"master_key":"new-seed-of-bot-a"}`)
	f := &fakeSeedsOps{t: t, own: fresh, fresh: fresh}
	generated, err := setupCrossSigningSeeds(path, legacy, f.ops())
	if err != nil {
		t.Fatal(err)
	}
	if !generated || f.generates != 1 {
		t.Errorf("generated = %v (%d calls), want new seeds once", generated, f.generates)
	}
	if f.loads != 1 {
		t.Errorf("tryLoad ran %d times, want once: the legacy file isn't read when the per-bot file exists", f.loads)
	}
	if got := statSeedsFile(t, path).data; !bytes.Equal(got, fresh) {
		t.Errorf("per-bot file holds %q, want the new seeds", got)
	}
	assertMode0600(t, path)
	for p, b := range before {
		a := statSeedsFile(t, p)
		if !bytes.Equal(a.data, b.data) || a.mode != b.mode || !a.modTime.Equal(b.modTime) {
			t.Errorf("%s changed: before %+v, after %+v", filepath.Base(p), b, a)
		}
	}
	if namesAfter := dirNames(t, dir); strings.Join(namesAfter, ",") != strings.Join(namesBefore, ",") {
		t.Errorf("folder holds %v, want %v", namesAfter, namesBefore)
	}
}

// A per-bot file whose seeds match loads without generating, and the legacy
// file isn't read.
func TestSetupCrossSigningSeedsLoadsOwnFile(t *testing.T) {
	dir := t.TempDir()
	path := crossSigningSeedsFile(dir, seedsBotA, seedsDevice)
	legacy := legacyCrossSigningSeedsFile(dir, seedsDevice)
	own := []byte(`{"master_key":"seed-of-bot-a"}`)
	writeSeedsFile(t, path, own)
	writeSeedsFile(t, legacy, []byte(`{"master_key":"seed-of-bot-b"}`))

	f := &fakeSeedsOps{t: t, own: own}
	generated, err := setupCrossSigningSeeds(path, legacy, f.ops())
	if err != nil {
		t.Fatal(err)
	}
	if generated || f.loads != 1 {
		t.Errorf("generated = %v, tryLoad ran %d times; want the per-bot seeds loaded once", generated, f.loads)
	}
	if _, err := os.Stat(legacy); err != nil {
		t.Errorf("legacy file gone: %v", err)
	}
}
