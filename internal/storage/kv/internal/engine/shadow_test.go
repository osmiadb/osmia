package engine

import (
	"fmt"
	"strings"
	"testing"

	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/storage/kv/internal/base"
	"github.com/osmiadb/osmia/internal/storage/kv/internal/manifest"
)

// readCount counts the bytes that the reads of the files that it opens return.
// It is for one goroutine.
type readCount struct {
	vfs.FS
	bytes uint64
}

func (c *readCount) Open(name string) (vfs.File, error) {
	f, err := c.FS.Open(name)
	if err != nil {
		return nil, err
	}
	return countedFile{File: f, count: c}, nil
}

type countedFile struct {
	vfs.File
	count *readCount
}

func (f countedFile) ReadAt(p []byte, off int64) (int, error) {
	n, err := f.File.ReadAt(p, off)
	f.count.bytes += uint64(n)
	return n, err
}

// A rewrite of a small data file whose two keys lie at the ends of the key
// space looks the keys up in the other places. It does not read the items
// between them, so the bytes that it reads do not grow with those places, and
// the bytes that it reports cover the bytes that it read.
func TestARewriteSeeksTheOtherPlacesToItsKeys(t *testing.T) {
	big := func(n int, ends ...base.Item) []base.Item {
		var out []base.Item
		for i := range n {
			out = append(out, val(fmt.Sprintf("k%06d", i), strings.Repeat("v", 100)))
		}
		if len(ends) == 2 {
			out = append([]base.Item{ends[0]}, append(out, ends[1])...)
		}
		return out
	}
	for _, c := range []struct {
		name string
		// level is the level of the rewritten file.
		level int
		specs func(n int) levelSpecs
	}{
		{"delete marks over a large older level", 0, func(n int) levelSpecs {
			return levelSpecs{
				0: {{file(mark("a"), mark("z"))}},
				6: {{file(big(n, val("a", "old"), val("z", "old"))...)}},
			}
		}},
		{"values under a large newer level", 6, func(n int) levelSpecs {
			return levelSpecs{
				5: {{file(big(n)...)}},
				6: {{file(val("a", "new"), val("z", "new"))}},
			}
		}},
	} {
		t.Run(c.name, func(t *testing.T) {
			read := func(n int) uint64 {
				count := &readCount{FS: vfs.NewMem()}
				e := mustOpen(t, options(count, mergeFixed(), nil))
				names := layout(t, e, c.specs(n))
				cur := e.current()
				at, run, ok := findFile(cur, names[c.level][0][0])
				if !ok {
					t.Fatal("the state has no file to rewrite")
				}
				// Open each file before the count: the open reads its filter,
				// which grows with the file.
				for level := range manifest.NumLevels {
					for _, f := range filesAt(cur, level) {
						if _, err := e.tables.reader(f); err != nil {
							t.Fatal(err)
						}
					}
				}
				in := filesOf(run, func(f base.FileName) bool { return f == names[c.level][0][0] })[0]
				stats := rewriteStats{read: in.file.Size}
				e.steps.lock()
				defer e.steps.unlock()
				before := count.bytes
				out, err := e.writeRewrite(cur, at, run, in, cur.Generation()+1, &stats, refDrops{})
				if err != nil {
					t.Fatal(err)
				}
				got := count.bytes - before
				if err := out.abort(nil); err != nil {
					t.Fatal(err)
				}
				if stats.itemsRead != 2 || stats.itemsWritten != 2 {
					t.Fatalf("the rewrite read %d items and wrote %d, want 2 and 2", stats.itemsRead, stats.itemsWritten)
				}
				if got <= in.file.Size || stats.read < got {
					t.Fatalf("the rewrite read %d bytes from the disk and reports %d, with a file of %d bytes", got, stats.read, in.file.Size)
				}
				return got
			}
			small, large := read(200), read(20000)
			if large > 2*small {
				t.Fatalf("the rewrite read %d bytes with 200 items in the other level and %d bytes with 20000", small, large)
			}
		})
	}
}
