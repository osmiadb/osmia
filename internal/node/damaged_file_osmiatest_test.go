//go:build osmiatest

package node

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io/fs"
	"math/rand/v2"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/osmiadb/osmia/internal/background"
	"github.com/osmiadb/osmia/internal/backup"
	"github.com/osmiadb/osmia/internal/backup/objstore"
	"github.com/osmiadb/osmia/internal/environment/atomicfile"
	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/environment/diskerr"
	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/format/ids"
	osmiav1 "github.com/osmiadb/osmia/internal/gen/osmia/v1"
	"github.com/osmiadb/osmia/internal/queryprocessor"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/storage/statemachine"
)

// everyKind is a closed data directory of a node, whose Data Shard shard has
// a file of every kind that a copy of the shard reads from the disk.
type everyKind struct {
	disk  *vfs.Mem
	shard ids.ShardID
	// files holds the largest file of each kind, by the extension of its
	// name.
	files map[string]string
}

// kindsOnDisk are the extensions of the files of everyKind.
var kindsOnDisk = []string{".data", ".value", ".cpart", ".seg"}

// newEveryKind makes an everyKind, whose value file is so large that a base
// sends it in more than one part.
func newEveryKind(t *testing.T) everyKind {
	t.Helper()
	k := everyKind{files: map[string]string{}}
	synctest.Test(t, func(t *testing.T) {
		c := openColNode(t)
		k.disk = c.disk.Base.(*vfs.Mem)
		c.ddl("CREATE STREAM ev (ws tk_string, n INT64, s STRING) TENANT KEY (ws)",
			"CREATE TABLE docs (tn tk_string, id INT64, body BYTES, PRIMARY KEY (id)) TENANT KEY (tn)")
		tns, shards := c.tenants(1, true)
		tn := tns[0]
		k.shard = shards[0].id
		c.insert(tn, 0, 200)
		rng := rand.NewChaCha8([32]byte{7})
		body := make([]byte, 256<<10)
		for i := range 40 {
			_, _ = rng.Read(body)
			if _, err := c.p.ExecuteTx(t.Context(), tn, []queryprocessor.Step{{
				SQL:    "INSERT INTO docs (id, body) VALUES ($p1, $p2)",
				Params: paramsOf(types.Int64Value(int64(i)), types.BytesValue(string(body))),
			}}, nil, nil); err != nil {
				t.Fatal(err)
			}
		}
		for i := range 30 {
			c.exec(tn, fmt.Sprintf("EMIT INTO ev (n, s) VALUES (%d, 'event %d')", i, i))
		}
		c.run()
		c.n.checkpointNow(t)
	})
	for _, layer := range []string{"kv", "columnar", "streams"} {
		k.find(t, filepath.Join(ShardDir("data", k.shard), layer))
	}
	for _, kind := range kindsOnDisk {
		if k.files[kind] == "" {
			t.Fatalf("the shard has no %s file: %v", kind, k.files)
		}
	}
	if size := k.size(t, k.files[".value"]); size <= objstore.MinMultipartPartSize {
		t.Fatalf("the value file has %d bytes, and a base sends it in one part", size)
	}
	return k
}

func (k everyKind) size(t *testing.T, name string) int64 {
	t.Helper()
	info, err := k.disk.Stat(name)
	if err != nil {
		t.Fatal(err)
	}
	return info.Size()
}

func (k everyKind) find(t *testing.T, dir string) {
	t.Helper()
	names, err := k.disk.List(dir)
	if err != nil {
		t.Fatal(err)
	}
	for _, name := range names {
		name = filepath.Join(dir, name)
		info, err := k.disk.Stat(name)
		if err != nil {
			t.Fatal(err)
		}
		if info.IsDir() {
			k.find(t, name)
			continue
		}
		if old, ok := k.files[filepath.Ext(name)]; !ok || info.Size() > k.size(t, old) {
			k.files[filepath.Ext(name)] = name
		}
	}
}

// flipBit changes one bit of the byte at off of the file name of disk.
func flipBit(t *testing.T, disk *vfs.Mem, name string, off int64) {
	t.Helper()
	f, err := disk.OpenReadWrite(name)
	if err != nil {
		t.Fatal(err)
	}
	b := make([]byte, 1)
	if _, err := f.ReadAt(b, off); err != nil {
		t.Fatal(err)
	}
	b[0] ^= 1
	_, err = f.WriteAt(b, off)
	if err := errors.Join(err, f.Close()); err != nil {
		t.Fatal(err)
	}
}

// sourceNode is a node that leads on a copy of the disk of an everyKind.
type sourceNode struct {
	n     *Node
	vc    *clock.Virtual
	disk  *vfs.Mem
	lines *bytes.Buffer
	codes *[]int
}

func openSource(t *testing.T, disk *vfs.Mem, dir string) *sourceNode {
	t.Helper()
	h, lines, codes := testHalter()
	s := &sourceNode{vc: clock.NewVirtual(clock.Real{}), disk: disk, lines: lines, codes: codes}
	// The node that made the disk moved its clock past the start of the
	// bubble, and the time of a node does not go back.
	if _, err := s.vc.Advance(24 * time.Hour); err != nil {
		t.Fatal(err)
	}
	var err error
	s.n, err = Open(withExecutor(t, Options{FS: disk, Dir: dir, Clock: s.vc, Stop: h.Stop}))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := s.n.Close(context.Background(), false); err != nil && len(*codes) == 0 {
			t.Errorf("Close: %v", err)
		}
	})
	if _, err := s.n.Lead(t.Context()); err != nil {
		t.Fatal(err)
	}
	return s
}

// wantStop fails the test unless s ended the process once with the event
// data_corrupted, whose line names the file.
func (s *sourceNode) wantStop(t *testing.T, name string) {
	t.Helper()
	if !slices.Equal(*s.codes, []int{1}) || !strings.Contains(s.lines.String(), "data_corrupted") || !strings.Contains(s.lines.String(), filepath.Base(name)) {
		t.Errorf("the exit codes are %v, and the log is %q, want the code 1 and one data_corrupted that names the file %s", *s.codes, s.lines, filepath.Base(name))
	}
}

// ship runs a shipper of s to store until each shard has a base and the
// backup has a point to restore, the process stopped, or a long time passed.
func (s *sourceNode) ship(t *testing.T, store objstore.Store) {
	t.Helper()
	s.shipWith(t, store, nodeBackupHost{n: s.n})
}

func (s *sourceNode) shipWith(t *testing.T, store objstore.Store, host backup.Host) {
	t.Helper()
	records := backup.NewRecordStore(backup.NewFileRecord(s.n.o.FS, s.n.o.Dir))
	shipper, err := backup.New(backup.Config{Store: store, URL: "mem://damaged-test", Retention: 24 * time.Hour, Records: records, Host: host, Clock: s.vc})
	if err != nil {
		t.Fatal(err)
	}
	for range 100 {
		for {
			next, err := shipper.Step(t.Context())
			if err != nil {
				if errors.Is(err, diskerr.ErrDataCorrupted) && len(*s.codes) != 0 {
					break
				}
				t.Fatal(err)
			}
			if len(*s.codes) != 0 || next != background.Now() {
				break
			}
		}
		if st := shipper.Stats(); len(*s.codes) != 0 || st.Lag.IsSome() && len(baseManifests(t, store, s.n)) == len(s.n.shards) {
			break
		}
		<-clock.NewElapsedTimer(time.Second).C()
	}
	if err := shipper.Close(); err != nil && len(*s.codes) == 0 {
		t.Fatal(err)
	}
}

// baseManifests returns the shards of n that have a base in store.
func baseManifests(t *testing.T, store objstore.Store, n *Node) []ids.ShardID {
	t.Helper()
	r, err := backup.OpenSnapshotReader(t.Context(), store)
	if err != nil {
		return nil
	}
	defer func() { _ = r.Close() }()
	var out []ids.ShardID
	for _, sh := range n.shards {
		if len(r.BaseManifests(sh.id)) != 0 {
			out = append(out, sh.id)
		}
	}
	return out
}

func wantNoDir(t *testing.T, disk *vfs.Mem, dir string) {
	t.Helper()
	if _, err := disk.Stat(dir); !errors.Is(err, fs.ErrNotExist) {
		t.Errorf("the copy made the data directory %s of a damaged file: %v", dir, err)
	}
}

// readAll restores the newest bases of store, and reads every byte of the
// state of each shard.
func readAll(t *testing.T, store objstore.Store) error {
	t.Helper()
	disk := vfs.NewMem()
	vc := clock.NewVirtual(clock.Real{})
	if _, err := vc.Advance(24 * time.Hour); err != nil {
		t.Fatal(err)
	}
	if _, err := backup.Restore(t.Context(), backup.RestoreOptions{FS: disk, Store: store, DataDir: "restored", Clock: vc}); err != nil {
		return err
	}
	s := openSource(t, disk, "restored")
	for _, sh := range s.n.shards {
		if _, err := s.n.VerifyShard(sh.id); err != nil {
			return err
		}
	}
	return nil
}

// TestNoCopyTakesADamagedFile changes one bit of a file of each kind of a
// running node, and lets each way that copies a shard read it. No reader of
// the node read the byte before. The node stops with data_corrupted, and no
// way leaves a copy that a start or a restore would use.
func TestNoCopyTakesADamagedFile(t *testing.T) {
	k := newEveryKind(t)
	ways := []struct {
		name string
		run  func(t *testing.T, disk *vfs.Mem, name string, off int64)
	}{
		{"base", func(t *testing.T, disk *vfs.Mem, name string, off int64) {
			s := openSource(t, disk, "data")
			flipBit(t, disk, name, off)
			store := objstore.NewMem()
			s.ship(t, store)
			s.wantStop(t, name)
			if slices.Contains(baseManifests(t, store, s.n), k.shard) {
				t.Errorf("the backup has a base with the damaged file, and reading what it restores gives: %v", readAll(t, store))
			}
		}},
		{"online clone", func(t *testing.T, disk *vfs.Mem, name string, off int64) {
			s := openSource(t, disk, "data")
			flipBit(t, disk, name, off)
			_, err := backup.CloneRemote(t.Context(), backup.CloneRemoteOptions{FS: disk, DataDir: "cloned", Clock: s.vc, Stream: func(ctx context.Context, on func(*osmiav1.CloneResponse) error) error {
				return backup.NewCloner(CloneHost(s.n)).StreamClone(ctx, on)
			}})
			if !errors.Is(err, diskerr.ErrDataCorrupted) {
				t.Errorf("CloneRemote = %v, want an error of corrupted data", err)
			}
			s.wantStop(t, name)
			wantNoDir(t, disk, "cloned")
		}},
		{"offline clone", func(t *testing.T, disk *vfs.Mem, name string, off int64) {
			flipBit(t, disk, name, off)
			vc := clock.NewVirtual(clock.Real{})
			if _, err := vc.Advance(24 * time.Hour); err != nil {
				t.Fatal(err)
			}
			_, err := backup.CloneLocal(t.Context(), backup.CloneLocalOptions{FS: disk, FromDir: "data", DataDir: "cloned", Clock: vc})
			if err == nil || !strings.Contains(err.Error(), filepath.Base(name)) {
				t.Errorf("CloneLocal = %v, want an error that names the file %s", err, filepath.Base(name))
			}
			wantNoDir(t, disk, "cloned")
		}},
		{"snapshot of a Journal", func(t *testing.T, disk *vfs.Mem, name string, off int64) {
			s := openSource(t, disk, "data")
			flipBit(t, disk, name, off)
			snap, err := shardApplier{n: s.n, sh: s.n.byID[k.shard]}.TakeSnapshot()
			if !errors.Is(err, diskerr.ErrDataCorrupted) {
				t.Errorf("TakeSnapshot = %v, want an error of corrupted data", err)
			}
			if err == nil {
				if err := snap.Close(); err != nil {
					t.Error(err)
				}
			}
			s.wantStop(t, name)
		}},
	}
	for _, kind := range kindsOnDisk {
		name := k.files[kind]
		size := k.size(t, name)
		for _, way := range ways {
			for _, off := range []int64{0, size / 2, size - 1} {
				t.Run(fmt.Sprintf("%s/%s/%d of %d", kind, way.name, off, size), func(t *testing.T) {
					synctest.Test(t, func(t *testing.T) { way.run(t, k.disk.Clone(), name, off) })
				})
			}
		}
	}
}

// changingStore calls part before each part of an object.
type changingStore struct {
	objstore.Store
	part func(int32) error
}

func (s changingStore) UploadPart(ctx context.Context, up objstore.MultipartUpload, n int32, data []byte) (objstore.CompletedPart, error) {
	if s.part != nil {
		if err := s.part(n); err != nil {
			return objstore.CompletedPart{}, err
		}
	}
	return s.Store.UploadPart(ctx, up, n, data)
}

type flipAfterCheckHost struct {
	backup.Host
	targetBase string
	change     func()
}

func (h flipAfterCheckHost) HoldShardCheckpoint(ctx context.Context, shardID ids.ShardID) (backup.HeldCheckpoint, error) {
	held, err := h.Host.HoldShardCheckpoint(ctx, shardID)
	if err != nil {
		return nil, err
	}
	return flipAfterCheckCheckpoint{HeldCheckpoint: held, targetBase: h.targetBase, change: h.change}, nil
}

type flipAfterCheckCheckpoint struct {
	backup.HeldCheckpoint
	targetBase string
	change     func()
}

func (c flipAfterCheckCheckpoint) Check(path string, mayRead func() error) (statemachine.FileSums, error) {
	sums, err := c.HeldCheckpoint.Check(path, mayRead)
	if err == nil && strings.HasSuffix(path, c.targetBase) {
		c.change()
	}
	return sums, err
}

// TestABaseSendsTheBytesThatItChecked changes one bit of a file after the
// shipper checked the file and before it sends it, as a disk that gives
// other bytes at the second read does. The object of the file never becomes
// whole with the changed bytes, so a base from a good disk after it does not
// use them.
func TestABaseSendsTheBytesThatItChecked(t *testing.T) {
	k := newEveryKind(t)
	run := func(t *testing.T, name string, wrap func(store objstore.Store, host backup.Host, change func()) (objstore.Store, backup.Host), stops bool) {
		synctest.Test(t, func(t *testing.T) {
			mem := objstore.NewMem()
			disk := k.disk.Clone()
			s := openSource(t, disk, "data")
			changed := false
			store, host := wrap(mem, nodeBackupHost{n: s.n}, func() {
				if !changed {
					changed = true
					flipBit(t, disk, name, 100)
				}
			})
			s.shipWith(t, store, host)
			if !changed {
				t.Fatal("the file did not change")
			}
			published := slices.Contains(baseManifests(t, mem, s.n), k.shard)
			if stops {
				s.wantStop(t, name)
			} else if len(*s.codes) != 0 || !published {
				t.Errorf("the backup published the base: %t, with the exit codes %v, want a base of the bytes from before the change", published, *s.codes)
			}
			if published {
				if err := readAll(t, mem); err != nil {
					t.Errorf("the base of the changed file: %v", err)
				}
			}

			nextDisk := k.disk.Clone()
			if state, err := vfs.ReadFile(disk, filepath.Join("data", backup.RecordFile)); err == nil {
				if err := atomicfile.Write(nextDisk, "data", filepath.Join("data", backup.RecordFile), state); err != nil {
					t.Fatal(err)
				}
			}
			next := openSource(t, nextDisk, "data")
			next.ship(t, mem)
			if len(*next.codes) != 0 {
				t.Fatalf("the process with the good disk stopped with the exit codes %v: %s", *next.codes, next.lines)
			}
			if left, err := mem.ListIncomplete(t.Context(), ""); err != nil || len(left) != 0 {
				t.Errorf("the base left the uploads %v: %v", left, err)
			}
			if err := readAll(t, mem); err != nil {
				t.Errorf("the base of the good files after it: %v", err)
			}
		})
	}
	for _, kind := range kindsOnDisk {
		t.Run(kind+"/after the check", func(t *testing.T) {
			name := k.files[kind]
			run(t, name, func(store objstore.Store, host backup.Host, change func()) (objstore.Store, backup.Host) {
				return store, flipAfterCheckHost{Host: host, targetBase: filepath.Base(name), change: change}
			}, true)
		})
	}
	t.Run(".value/before a part is sent again", func(t *testing.T) {
		run(t, k.files[".value"], func(store objstore.Store, host backup.Host, change func()) (objstore.Store, backup.Host) {
			failed := false
			return changingStore{Store: store, part: func(int32) error {
				if failed {
					return nil
				}
				failed = true
				change()
				return errors.New("the destination failed once")
			}}, host
		}, false)
	})
}
