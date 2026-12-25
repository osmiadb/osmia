package backup

import (
	"crypto/sha256"
	"errors"
	"fmt"
	"hash/crc32"
	"strings"
	"testing"
	"time"

	"github.com/osmiadb/osmia/internal/backup/objstore"
	"github.com/osmiadb/osmia/internal/format/backupfmt"
)

// TestAReadOfABaseRefusesBytesOfAnotherName reads a file of a base whose
// manifest and object name the checksums of the bytes that the backup sent.
// The read fails, and names the object, when those bytes are not the bytes
// that the name of the file stands for.
func TestAReadOfABaseRefusesBytesOfAnotherName(t *testing.T) {
	dbID, store := mustDBID(t), objstore.NewMem()
	good, damaged := []byte("the bytes of the file"), []byte("the bytes of the filf")
	for _, format := range []string{"kv/%x.data", "kv/%x.value", "columnar/%x.cpart"} {
		name := fmt.Sprintf(format, sha256.Sum256(good))
		for _, sent := range [][]byte{good, damaged} {
			writeTestManifest(t, store, dbID, "meta", 1, 0, time.Unix(1, 0), map[string][]byte{name: sent})
			_, err := readVerifiedBaseObject(t.Context(), store, dbID, "meta", backupfmt.BaseFile{
				Path: name, SHA256: sha256.Sum256(sent), Size: uint64(len(sent)), CRC32C: crc32.Checksum(sent, crc32cTable),
			})
			if string(sent) == string(good) {
				if err != nil {
					t.Errorf("the read of %s = %v", name, err)
				}
				continue
			}
			if _, ok := errors.AsType[*ArchiveError](err); !ok || !strings.Contains(err.Error(), fmt.Sprintf("shards/meta/objects/%x", sha256.Sum256(sent))) {
				t.Errorf("the read of %s with other bytes = %v, want an *ArchiveError that names the object", name, err)
			}
		}
	}
}
