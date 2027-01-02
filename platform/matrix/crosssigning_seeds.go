package matrix

// The cross-signing seeds file. Each bot keeps its cross-signing private key
// seeds in a file named by its user ID and its device ID, so bots that share
// a device ID and a home folder never read, replace or delete each other's
// seeds. An older release named the file by device ID alone; a bot moves that
// file to its own name only when the seeds in it are its own.
//
// This file has no build tag, so its tests run in every build; the crypto
// calls stay in verification.go, behind the goolm tag.

import (
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"

	"maunium.net/go/mautrix/id"
)

// crossSigningSeedsFile is the seeds file of the bot userID on device
// deviceID in dir. The user ID is encoded by seedsUserPart: the name holds no
// path separator or drive colon, two user IDs don't give the same name, and a
// case-insensitive filesystem can't fold two names into one.
func crossSigningSeedsFile(dir string, userID id.UserID, deviceID id.DeviceID) string {
	return filepath.Join(dir, fmt.Sprintf("matrix-cross-signing-%s-%s.json", seedsUserPart(userID), deviceID))
}

// maxHexUserID is the longest user ID, in bytes, kept as plain hex, so the
// file name stays under the 255-byte limit of common filesystems.
const maxHexUserID = 100

// seedsUserPart encodes userID for a file name. A user ID up to maxHexUserID
// bytes is its hex form, which always starts with "40" (the '@'); a longer
// one is "s" and the hex SHA-256 of the ID, so the two forms never meet.
func seedsUserPart(userID id.UserID) string {
	if len(userID) <= maxHexUserID {
		return hex.EncodeToString([]byte(userID))
	}
	sum := sha256.Sum256([]byte(userID))
	return "s" + hex.EncodeToString(sum[:])
}

// legacyCrossSigningSeedsFile is the device-ID-only name an older release
// used. Any bot on that device ID may have written it.
func legacyCrossSigningSeedsFile(dir string, deviceID id.DeviceID) string {
	return filepath.Join(dir, fmt.Sprintf("matrix-cross-signing-%s.json", deviceID))
}

// seedsOps are the crypto steps setupCrossSigningSeeds runs on the files.
type seedsOps struct {
	// tryLoad imports the seeds in data and returns nil when they sign this
	// bot's own device. On an error it leaves no seeds loaded.
	tryLoad func(data []byte) error
	// generate makes, imports and publishes new seeds and returns them
	// encoded for the file.
	generate func() ([]byte, error)
}

// setupCrossSigningSeeds loads this bot's seeds from path, or from the legacy
// file when path doesn't exist yet, else generates new seeds and saves them at
// path with mode 0600. It removes or replaces only the file at path, which is
// this bot's alone; a legacy file whose seeds aren't this bot's is left alone.
// generated reports whether new seeds were made.
func setupCrossSigningSeeds(path, legacyPath string, ops seedsOps) (generated bool, err error) {
	data, readErr := os.ReadFile(path)
	switch {
	case readErr == nil:
		loadErr := ops.tryLoad(data)
		if loadErr == nil {
			return false, nil
		}
		slog.Warn("matrix: saved seeds don't match server, regenerating", "error", loadErr)
		_ = os.Remove(path)
	case errors.Is(readErr, os.ErrNotExist):
		if loadLegacyCrossSigningSeeds(path, legacyPath, ops) {
			return false, nil
		}
	default:
		slog.Warn("matrix: cannot read cross-signing seeds, regenerating", "path", path, "error", readErr)
	}

	seeds, err := ops.generate()
	if err != nil {
		return false, err
	}
	// writeFileAtomic creates the file with mode 0600: the seeds are private keys.
	if err := writeFileAtomic(path, seeds); err != nil {
		slog.Warn("matrix: failed to save cross-signing seeds", "path", path, "error", err)
	}
	return true, nil
}

// loadLegacyCrossSigningSeeds tries the legacy file's seeds. When they are
// this bot's, it saves them at path and removes the legacy file, and reports
// true. When they aren't, the file may be another bot's and stays as it is.
func loadLegacyCrossSigningSeeds(path, legacyPath string, ops seedsOps) bool {
	data, err := os.ReadFile(legacyPath)
	if err != nil {
		return false
	}
	if loadErr := ops.tryLoad(data); loadErr != nil {
		slog.Info("matrix: legacy cross-signing seeds do not match this bot, leaving them", "path", legacyPath, "error", loadErr)
		return false
	}
	if err := writeFileAtomic(path, data); err != nil {
		// The seeds are loaded; keep the legacy file so the next start can move it.
		slog.Warn("matrix: failed to move cross-signing seeds to the per-bot file", "path", path, "error", err)
		return true
	}
	if err := os.Remove(legacyPath); err != nil {
		slog.Warn("matrix: failed to remove legacy cross-signing seeds", "path", legacyPath, "error", err)
	}
	slog.Info("matrix: moved cross-signing seeds to the per-bot file", "path", path)
	return true
}
