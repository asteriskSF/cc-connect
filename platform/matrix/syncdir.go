//go:build !windows

package matrix

import "os"

// syncDir is the folder-sync step of writeFileAtomic; tests replace it.
var syncDir = syncDirOS

// syncDirOS flushes the folder's entries to disk, so a rename into it
// survives a power loss or a kernel crash (fsync(2): syncing a file does not
// sync the entry in its folder).
func syncDirOS(dir string) error {
	d, err := os.Open(dir)
	if err != nil {
		return err
	}
	if err := d.Sync(); err != nil {
		_ = d.Close()
		return err
	}
	return d.Close()
}
