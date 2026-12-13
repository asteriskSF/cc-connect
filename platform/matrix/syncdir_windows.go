//go:build windows

package matrix

// syncDir is the folder-sync step of writeFileAtomic; tests replace it.
var syncDir = syncDirOS

// syncDirOS does nothing on Windows, which can't sync a folder; a rename there
// keeps its earlier durability.
func syncDirOS(string) error { return nil }
