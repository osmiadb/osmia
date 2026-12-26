package harness

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io/fs"
	"maps"
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"testing"

	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/format/shardmap"
	"github.com/osmiadb/osmia/internal/journal/commitlog"
	"github.com/osmiadb/osmia/internal/journal/gate"
	"github.com/osmiadb/osmia/internal/journal/journaltest"
	"github.com/osmiadb/osmia/internal/queryprocessor/authz"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
)

func mustIssuerPutMutation(t *testing.T, id ids.ObjectID, name string, gen authz.IssuerGeneration) logentry.Mutation {
	t.Helper()
	issName, err := authz.ParseIssuerName(name)
	if err != nil {
		t.Fatalf("parse issuer name %q: %v", name, err)
	}
	claim, err := authz.ParseIssuerClaim("https://issuer.example/" + name)
	if err != nil {
		t.Fatalf("parse issuer claim for %q: %v", name, err)
	}
	jwksURL, err := authz.ParseJWKSURL("https://issuer.example/" + name + "/jwks")
	if err != nil {
		t.Fatalf("parse jwks url for %q: %v", name, err)
	}
	aud, err := authz.ParseAudience("osmia")
	if err != nil {
		t.Fatalf("parse audience: %v", err)
	}
	role, err := authz.ParseRoleName("r_jwks")
	if err != nil {
		t.Fatalf("parse role: %v", err)
	}
	val, err := catalog.EncodeTokenIssuerRecord(catalog.TokenIssuerRecord{
		Name:       issName,
		Issuer:     claim,
		JWKSURL:    jwksURL,
		Audience:   aud,
		Roles:      []authz.RoleName{role},
		Generation: gen,
	})
	if err != nil {
		t.Fatalf("encode issuer record %q: %v", name, err)
	}
	return logentry.TablePut{Key: catalog.IssuerKey(id), Value: val}
}

func mustEncodeMutations(t *testing.T, muts ...logentry.Mutation) []byte {
	t.Helper()
	data, err := logentry.EncodeEntry(logentry.Entry{Mutations: muts})
	if err != nil {
		t.Fatalf("encode log entry: %v", err)
	}
	return data
}

func appendWALEntry(t *testing.T, ctx context.Context, sh *commitlog.ShardLog, data []byte) logentry.LSN {
	t.Helper()
	ticket := journaltest.MustAppend(t, ctx, sh, data)
	if err := sh.WaitCommitted(ctx, ticket); err != nil {
		t.Fatalf("wait WAL entry committed: %v", err)
	}
	return ticket.LSN()
}

func moveWALSegmentToRemoved(t *testing.T, walDir, removedDir string, seq uint64) {
	t.Helper()
	name := fmt.Sprintf("%020d%s", seq, walSuffix)
	src := filepath.Join(walDir, name)
	if err := linkInto(removedDir)(src); err != nil {
		t.Fatalf("link %s into %s: %v", src, removedDir, err)
	}
	if err := os.Remove(src); err != nil {
		t.Fatalf("unlink %s: %v", src, err)
	}
}

func segmentFilePath(dir string, seq uint64) string {
	return filepath.Join(dir, fmt.Sprintf("%020d%s", seq, walSuffix))
}

func writeSegmentedWAL(t *testing.T, ctx context.Context, walDir string, count int) ([]commitlog.FrameEntry, []uint64) {
	t.Helper()
	cl, err := commitlog.Open(vfs.OS{}, walDir, commitlog.Options{SegmentSize: 1, Gate: gate.New(gate.Config{})})
	if err != nil {
		t.Fatalf("open commitlog: %v", err)
	}
	meta, err := cl.Shard(shardmap.MetaID)
	if err != nil {
		_ = cl.Close()
		t.Fatalf("open Meta shard: %v", err)
	}
	global, err := cl.Shard(shardmap.GlobalID)
	if err != nil {
		_ = meta.Close()
		_ = cl.Close()
		t.Fatalf("open Global shard: %v", err)
	}
	var want []commitlog.FrameEntry
	for i := range count {
		seq := i + 1
		if seq == count {
			data := mustEncodeMutations(t, logentry.TablePut{Key: []byte("g"), Value: []byte{byte(seq)}})
			lsn := appendWALEntry(t, ctx, global, data)
			want = append(want, commitlog.FrameEntry{ShardID: shardmap.GlobalID, LSN: lsn, Data: data})
			continue
		}
		mut := mustIssuerPutMutation(t, ids.ObjectID(100+seq), fmt.Sprintf("iss_%d", seq), 1)
		data := mustEncodeMutations(t, mut)
		lsn := appendWALEntry(t, ctx, meta, data)
		want = append(want, commitlog.FrameEntry{ShardID: shardmap.MetaID, LSN: lsn, Data: data})
	}
	if err := global.Close(); err != nil {
		_ = meta.Close()
		_ = cl.Close()
		t.Fatalf("close Global shard: %v", err)
	}
	if err := meta.Close(); err != nil {
		_ = cl.Close()
		t.Fatalf("close Meta shard: %v", err)
	}
	if err := cl.Close(); err != nil {
		t.Fatalf("close commitlog: %v", err)
	}
	seqs := listWALSeqs(t, walDir)
	if len(seqs) != count {
		t.Fatalf("got %d segments %v in %s, want %d", len(seqs), seqs, walDir, count)
	}
	return want, seqs
}

func listWALSeqs(t *testing.T, dir string) []uint64 {
	t.Helper()
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatalf("read dir %s: %v", dir, err)
	}
	var seqs []uint64
	for _, e := range entries {
		base, ok := strings.CutSuffix(e.Name(), walSuffix)
		if !ok {
			continue
		}
		var seq uint64
		if _, err := fmt.Sscanf(base, "%d", &seq); err != nil {
			t.Fatalf("parse segment name %q: %v", e.Name(), err)
		}
		seqs = append(seqs, seq)
	}
	return seqs
}

func assertFramesEqual(t *testing.T, got, want []commitlog.FrameEntry) {
	t.Helper()
	if len(got) != len(want) {
		t.Fatalf("got %d frames, want %d", len(got), len(want))
	}
	for i := range want {
		if got[i].ShardID != want[i].ShardID || got[i].LSN != want[i].LSN || !bytes.Equal(got[i].Data, want[i].Data) {
			t.Fatalf("frame %d = (%q, %d, %x), want (%q, %d, %x)",
				i, got[i].ShardID, got[i].LSN, got[i].Data, want[i].ShardID, want[i].LSN, want[i].Data)
		}
	}
}

func TestLiveWALBetweenDirsArchivalRace(t *testing.T) {
	ctx := t.Context()
	root := t.TempDir()
	walDir := filepath.Join(root, serverWALDir)
	removed := filepath.Join(root, removedWALDir)
	if err := os.MkdirAll(removed, 0o755); err != nil {
		t.Fatal(err)
	}
	want, seqs := writeSegmentedWAL(t, ctx, walDir, 12)
	for _, seq := range seqs[:9] {
		moveWALSegmentToRemoved(t, walDir, removed, seq)
	}
	gap1, gap2, tail := seqs[9], seqs[10], seqs[11]

	unhookedInto := filepath.Join(root, "unhooked")
	gotUnhooked, err := readLiveCommitLogFrames(ctx, walDir, removed, unhookedInto)
	if err != nil {
		t.Fatalf("readLiveCommitLogFrames without race: %v", err)
	}
	assertFramesEqual(t, gotUnhooked, want)

	hookedInto := filepath.Join(root, "hooked")
	if err := os.Mkdir(hookedInto, 0o755); err != nil {
		t.Fatal(err)
	}
	moved := false
	hooks := liveCopyHooks{
		betweenDirs: func() {
			moved = true
			moveWALSegmentToRemoved(t, walDir, removed, gap1)
			moveWALSegmentToRemoved(t, walDir, removed, gap2)
		},
	}
	if err := copyLiveSegmentsWithHooks(walDir, removed, hookedInto, hooks); err != nil {
		t.Fatalf("copyLiveSegmentsWithHooks: %v", err)
	}
	if !moved {
		t.Fatal("betweenDirs hook did not run")
	}
	gotHooked, err := scanCopiedCommitLogFrames(ctx, hookedInto)
	if err != nil {
		t.Fatalf("scanCopiedCommitLogFrames after betweenDirs archival: %v", err)
	}
	assertFramesEqual(t, gotHooked, want)

	// Reproduce the removed-first gap failure deterministically.
	badRoot := t.TempDir()
	badWAL := filepath.Join(badRoot, serverWALDir)
	badRemoved := filepath.Join(badRoot, removedWALDir)
	badInto := filepath.Join(badRoot, "bad")
	if err := os.MkdirAll(badRemoved, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.Mkdir(badInto, 0o755); err != nil {
		t.Fatal(err)
	}
	_, badSeqs := writeSegmentedWAL(t, ctx, badWAL, 12)
	for _, seq := range badSeqs[:9] {
		moveWALSegmentToRemoved(t, badWAL, badRemoved, seq)
	}
	if err := copySegments(badRemoved, badInto); err != nil {
		t.Fatalf("copySegments(removed): %v", err)
	}
	moveWALSegmentToRemoved(t, badWAL, badRemoved, gap1)
	moveWALSegmentToRemoved(t, badWAL, badRemoved, gap2)
	if err := copySegments(badWAL, badInto); err != nil {
		t.Fatalf("copySegments(walDir): %v", err)
	}
	wantGap := fmt.Sprintf("has sequence number %d, expected %d", tail, gap1)
	if _, err := scanCopiedCommitLogFrames(ctx, badInto); err == nil {
		t.Fatalf("removed-then-walDir copy unexpectedly succeeded after moving segments %d and %d", gap1, gap2)
	} else if !strings.Contains(err.Error(), wantGap) {
		t.Fatalf("removed-then-walDir error = %q, want substring %q", err.Error(), wantGap)
	}
}

func TestCopyLiveWALFileUnlinkedMidPass(t *testing.T) {
	ctx := t.Context()
	root := t.TempDir()
	walDir := filepath.Join(root, serverWALDir)
	removed := filepath.Join(root, removedWALDir)
	into := filepath.Join(root, "copy")
	if err := os.MkdirAll(removed, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.Mkdir(into, 0o755); err != nil {
		t.Fatal(err)
	}
	want, seqs := writeSegmentedWAL(t, ctx, walDir, 6)
	for _, seq := range seqs[:3] {
		moveWALSegmentToRemoved(t, walDir, removed, seq)
	}

	targetSeq := seqs[3]
	target := filepath.Base(segmentFilePath(walDir, targetSeq))
	triggered := false
	hooks := liveCopyHooks{
		beforeReadWALFile: func(name string) {
			if name == target {
				triggered = true
				moveWALSegmentToRemoved(t, walDir, removed, targetSeq)
			}
		},
	}
	if err := copyLiveSegmentsWithHooks(walDir, removed, into, hooks); err != nil {
		t.Fatalf("copyLiveSegmentsWithHooks: %v", err)
	}
	if !triggered {
		t.Fatalf("beforeReadWALFile hook did not trigger for %s", target)
	}
	got, err := scanCopiedCommitLogFrames(ctx, into)
	if err != nil {
		t.Fatalf("scanCopiedCommitLogFrames: %v", err)
	}
	assertFramesEqual(t, got, want)
}

func TestCopyLiveWALReadErrorNotSwallowed(t *testing.T) {
	ctx := t.Context()
	root := t.TempDir()
	walDir := filepath.Join(root, serverWALDir)
	removed := filepath.Join(root, removedWALDir)
	into := filepath.Join(root, "copy")
	if err := os.MkdirAll(removed, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.Mkdir(into, 0o755); err != nil {
		t.Fatal(err)
	}
	_, seqs := writeSegmentedWAL(t, ctx, walDir, 4)
	targetSeq := seqs[len(seqs)-1]
	target := filepath.Base(segmentFilePath(walDir, targetSeq))
	triggered := false
	hooks := liveCopyHooks{
		beforeReadWALFile: func(name string) {
			if name != target {
				return
			}
			triggered = true
			path := segmentFilePath(walDir, targetSeq)
			if err := os.Remove(path); err != nil {
				t.Fatalf("remove %s: %v", path, err)
			}
			if err := os.Mkdir(path, 0o755); err != nil {
				t.Fatalf("replace %s with directory: %v", path, err)
			}
		},
	}
	err := copyLiveSegmentsWithHooks(walDir, removed, into, hooks)
	if !triggered {
		t.Fatalf("beforeReadWALFile hook did not trigger for %s", target)
	}
	if err == nil {
		t.Fatalf("copyLiveSegmentsWithHooks unexpectedly succeeded when reading %s failed with EISDIR", target)
	}
	if errors.Is(err, fs.ErrNotExist) {
		t.Fatalf("copyLiveSegmentsWithHooks error = %v, want non-ErrNotExist error", err)
	}
	if !errors.Is(err, syscall.EISDIR) {
		t.Fatalf("copyLiveSegmentsWithHooks error = %v, want EISDIR", err)
	}
}

func TestCopyLiveWALRemovedMissingFileFails(t *testing.T) {
	ctx := t.Context()
	root := t.TempDir()
	walDir := filepath.Join(root, serverWALDir)
	removed := filepath.Join(root, removedWALDir)
	into := filepath.Join(root, "copy")
	if err := os.MkdirAll(removed, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.Mkdir(into, 0o755); err != nil {
		t.Fatal(err)
	}
	_, seqs := writeSegmentedWAL(t, ctx, walDir, 4)
	targetSeq := seqs[0]
	moveWALSegmentToRemoved(t, walDir, removed, targetSeq)
	target := filepath.Base(segmentFilePath(removed, targetSeq))
	triggered := false
	hooks := liveCopyHooks{
		beforeReadRemovedFile: func(name string) {
			if name != target {
				return
			}
			triggered = true
			path := segmentFilePath(removed, targetSeq)
			if err := os.Remove(path); err != nil {
				t.Fatalf("unlink %s: %v", path, err)
			}
		},
	}
	err := copyLiveSegmentsWithHooks(walDir, removed, into, hooks)
	if !triggered {
		t.Fatalf("beforeReadRemovedFile hook did not trigger for %s", target)
	}
	if !errors.Is(err, fs.ErrNotExist) {
		t.Fatalf("copyLiveSegmentsWithHooks error = %v, want fs.ErrNotExist", err)
	}
}

func TestCopyLiveWALActiveTailExtendedAndArchivedBetweenPasses(t *testing.T) {
	ctx := t.Context()
	root := t.TempDir()
	walDir := filepath.Join(root, serverWALDir)
	removed := filepath.Join(root, removedWALDir)
	into := filepath.Join(root, "copy")
	if err := os.MkdirAll(removed, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.Mkdir(into, 0o755); err != nil {
		t.Fatal(err)
	}
	disk := newKeepDisk(vfs.OS{}, walDir, linkInto(removed))
	cl, err := commitlog.Open(disk, walDir, commitlog.Options{SegmentSize: 4 << 10, Gate: gate.New(gate.Config{})})
	if err != nil {
		t.Fatalf("open commitlog: %v", err)
	}
	meta, err := cl.Shard(shardmap.MetaID)
	if err != nil {
		_ = cl.Close()
		t.Fatalf("open Meta shard: %v", err)
	}
	frameA := mustEncodeMutations(t, mustIssuerPutMutation(t, 1, "iss_a", 1))
	frameB := mustEncodeMutations(t, mustIssuerPutMutation(t, 2, "iss_b", 1))
	frameC := mustEncodeMutations(t, mustIssuerPutMutation(t, 3, "iss_c", 1))
	lsnA := appendWALEntry(t, ctx, meta, frameA)
	// First append registers MetaID and pops empty segment 1 into removed, so
	// activeSeq is segment 2.
	activeSeqs := listWALSeqs(t, walDir)
	if len(activeSeqs) != 1 {
		_ = meta.Close()
		_ = cl.Close()
		t.Fatalf("expected 1 active segment in walDir, got %v", activeSeqs)
	}
	activeSeq := activeSeqs[0]
	nextSeq := activeSeq + 1
	want := []commitlog.FrameEntry{
		{ShardID: shardmap.MetaID, LSN: lsnA, Data: frameA},
	}

	hooked := false
	hooks := liveCopyHooks{
		betweenDirs: func() {
			hooked = true
			if _, err := os.Stat(segmentFilePath(walDir, nextSeq)); err == nil {
				t.Fatalf("expected segment %d not to exist before extending active segment %d", nextSeq, activeSeq)
			}
			lsnB := appendWALEntry(t, ctx, meta, frameB)
			want = append(want, commitlog.FrameEntry{ShardID: shardmap.MetaID, LSN: lsnB, Data: frameB})
			if _, err := os.Stat(segmentFilePath(walDir, nextSeq)); err == nil {
				t.Fatalf("expected frame B to extend active segment %d before rotation", activeSeq)
			}
			if err := cl.Cut(); err != nil {
				t.Fatalf("cut before checkpoint frame B: %v", err)
			}
			if err := meta.Checkpointed(lsnB); err != nil {
				t.Fatalf("checkpoint frame B: %v", err)
			}
			if _, err := os.Stat(segmentFilePath(walDir, activeSeq)); !os.IsNotExist(err) {
				t.Fatalf("expected segment %d unlinked from walDir after checkpoint, got %v", activeSeq, err)
			}
			if _, err := os.Stat(segmentFilePath(removed, activeSeq)); err != nil {
				t.Fatalf("expected sealed segment %d in removed: %v", activeSeq, err)
			}
			lsnC := appendWALEntry(t, ctx, meta, frameC)
			want = append(want, commitlog.FrameEntry{ShardID: shardmap.MetaID, LSN: lsnC, Data: frameC})
			if err := cl.Cut(); err != nil {
				t.Fatalf("cut before checkpoint frame C: %v", err)
			}
			if err := meta.Checkpointed(lsnC); err != nil {
				t.Fatalf("checkpoint frame C: %v", err)
			}
			if _, err := os.Stat(segmentFilePath(removed, nextSeq)); err != nil {
				t.Fatalf("expected sealed segment %d in removed: %v", nextSeq, err)
			}
		},
	}
	copyErr := copyLiveSegmentsWithHooks(walDir, removed, into, hooks)
	metaCloseErr := meta.Close()
	clCloseErr := cl.Close()
	if copyErr != nil {
		t.Fatalf("copyLiveSegmentsWithHooks: %v", copyErr)
	}
	if metaCloseErr != nil {
		t.Fatalf("close Meta shard: %v", metaCloseErr)
	}
	if clCloseErr != nil {
		t.Fatalf("close commitlog: %v", clCloseErr)
	}
	if !hooked {
		t.Fatal("betweenDirs hook did not run")
	}

	copiedActive, err := os.ReadFile(segmentFilePath(into, activeSeq))
	if err != nil {
		t.Fatalf("read copied segment %d: %v", activeSeq, err)
	}
	sealedActive, err := os.ReadFile(segmentFilePath(removed, activeSeq))
	if err != nil {
		t.Fatalf("read sealed segment %d: %v", activeSeq, err)
	}
	if !bytes.Equal(copiedActive, sealedActive) {
		t.Fatalf("segment %d in copy was not overwritten with sealed segment %d from removed", activeSeq, activeSeq)
	}
	got, err := scanCopiedCommitLogFrames(ctx, into)
	if err != nil {
		t.Fatalf("scanCopiedCommitLogFrames: %v", err)
	}
	assertFramesEqual(t, got, want)
}

func TestLiveWALMissingSegmentStillReportsGap(t *testing.T) {
	ctx := t.Context()
	root := t.TempDir()
	walDir := filepath.Join(root, serverWALDir)
	removed := filepath.Join(root, removedWALDir)
	into := filepath.Join(root, "copy")
	if err := os.MkdirAll(removed, 0o755); err != nil {
		t.Fatal(err)
	}
	_, seqs := writeSegmentedWAL(t, ctx, walDir, 5)
	for _, seq := range seqs[:2] {
		moveWALSegmentToRemoved(t, walDir, removed, seq)
	}
	missing, after := seqs[2], seqs[3]
	// Delete segment without linking it into removed to simulate real loss.
	if err := os.Remove(segmentFilePath(walDir, missing)); err != nil {
		t.Fatal(err)
	}
	_, err := readLiveCommitLogFrames(ctx, walDir, removed, into)
	if err == nil {
		t.Fatalf("readLiveCommitLogFrames unexpectedly succeeded with missing segment %d", missing)
	}
	wantGap := fmt.Sprintf("has sequence number %d, expected %d", after, missing)
	if !strings.Contains(err.Error(), wantGap) {
		t.Fatalf("missing segment error = %q, want substring %q", err.Error(), wantGap)
	}
}

func TestReadIssuerIDsTracksLifecycleAndRequiresMeta(t *testing.T) {
	ctx := t.Context()

	t.Run("lifecycle", func(t *testing.T) {
		root := t.TempDir()
		dataDir := filepath.Join(root, "data")
		walDir := filepath.Join(dataDir, serverWALDir)
		removed := filepath.Join(root, removedWALDir)
		if err := os.MkdirAll(dataDir, 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.MkdirAll(removed, 0o755); err != nil {
			t.Fatal(err)
		}
		cl, err := commitlog.Open(vfs.OS{}, walDir, commitlog.Options{SegmentSize: 1, Gate: gate.New(gate.Config{})})
		if err != nil {
			t.Fatalf("open commitlog: %v", err)
		}
		meta, err := cl.Shard(shardmap.MetaID)
		if err != nil {
			_ = cl.Close()
			t.Fatalf("open Meta shard: %v", err)
		}
		global, err := cl.Shard(shardmap.GlobalID)
		if err != nil {
			_ = meta.Close()
			_ = cl.Close()
			t.Fatalf("open Global shard: %v", err)
		}
		appendWALEntry(t, ctx, global, mustEncodeMutations(t, logentry.TablePut{Key: []byte("g1"), Value: []byte("v1")}))
		appendWALEntry(t, ctx, meta, mustEncodeMutations(t,
			mustIssuerPutMutation(t, 101, "alpha", 1),
			mustIssuerPutMutation(t, 102, "beta", 1),
			logentry.TablePut{Key: []byte{0x99, 1}, Value: []byte("ignored")},
		))
		appendWALEntry(t, ctx, meta, mustEncodeMutations(t,
			logentry.TableDelete{Key: catalog.IssuerKey(101)},
			logentry.TableDelete{Key: []byte{0x99, 1}},
		))
		appendWALEntry(t, ctx, meta, mustEncodeMutations(t,
			mustIssuerPutMutation(t, 205, "alpha", 1),
			mustIssuerPutMutation(t, 102, "beta_renamed", 2),
		))
		appendWALEntry(t, ctx, global, mustEncodeMutations(t, logentry.TablePut{Key: []byte("g2"), Value: []byte("v2")}))
		if err := global.Close(); err != nil {
			_ = meta.Close()
			_ = cl.Close()
			t.Fatalf("close Global shard: %v", err)
		}
		if err := meta.Close(); err != nil {
			_ = cl.Close()
			t.Fatalf("close Meta shard: %v", err)
		}
		if err := cl.Close(); err != nil {
			t.Fatalf("close commitlog: %v", err)
		}
		seqs := listWALSeqs(t, walDir)
		if len(seqs) < 3 {
			t.Fatalf("expected at least 3 segments, got %v", seqs)
		}
		moveWALSegmentToRemoved(t, walDir, removed, seqs[0])
		moveWALSegmentToRemoved(t, walDir, removed, seqs[1])

		got, err := readIssuerIDs(ctx, root, dataDir, removed, 1)
		if err != nil {
			t.Fatalf("readIssuerIDs: %v", err)
		}
		want := map[string]uint64{"alpha": 205, "beta_renamed": 102}
		if !maps.Equal(got, want) {
			t.Fatalf("readIssuerIDs = %v, want %v", got, want)
		}
	})

	t.Run("missing_meta", func(t *testing.T) {
		root := t.TempDir()
		dataDir := filepath.Join(root, "data")
		walDir := filepath.Join(dataDir, serverWALDir)
		removed := filepath.Join(root, removedWALDir)
		if err := os.MkdirAll(dataDir, 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.MkdirAll(removed, 0o755); err != nil {
			t.Fatal(err)
		}
		cl, err := commitlog.Open(vfs.OS{}, walDir, commitlog.Options{SegmentSize: 1, Gate: gate.New(gate.Config{})})
		if err != nil {
			t.Fatalf("open commitlog: %v", err)
		}
		global, err := cl.Shard(shardmap.GlobalID)
		if err != nil {
			_ = cl.Close()
			t.Fatalf("open Global shard: %v", err)
		}
		appendWALEntry(t, ctx, global, mustEncodeMutations(t, logentry.TablePut{Key: []byte("g"), Value: []byte("v")}))
		if err := global.Close(); err != nil {
			_ = cl.Close()
			t.Fatalf("close Global shard: %v", err)
		}
		if err := cl.Close(); err != nil {
			t.Fatalf("close commitlog: %v", err)
		}
		_, err = readIssuerIDs(ctx, root, dataDir, removed, 1)
		if err == nil {
			t.Fatal("readIssuerIDs unexpectedly succeeded without Meta shard frames")
		}
		if err.Error() != "meta shard missing from WAL readback" {
			t.Fatalf("readIssuerIDs error = %q, want %q", err.Error(), "meta shard missing from WAL readback")
		}
	})

	t.Run("non_contiguous_meta_lsn", func(t *testing.T) {
		root := t.TempDir()
		dataDir := filepath.Join(root, "data")
		walDir := filepath.Join(dataDir, serverWALDir)
		removed := filepath.Join(root, removedWALDir)
		if err := os.MkdirAll(dataDir, 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.MkdirAll(removed, 0o755); err != nil {
			t.Fatal(err)
		}
		_, seqs := writeSegmentedWAL(t, ctx, walDir, 4)
		// Drop the oldest Meta segment without archiving it so CommitLog opens at LSN 2.
		if err := os.Remove(segmentFilePath(walDir, seqs[0])); err != nil {
			t.Fatal(err)
		}
		_, err := readIssuerIDs(ctx, root, dataDir, removed, 1)
		if err == nil {
			t.Fatalf("readIssuerIDs unexpectedly succeeded after deleting oldest Meta segment %d", seqs[0])
		}
		const want = "has LSN 2, want contiguous LSN 1"
		if !strings.Contains(err.Error(), want) {
			t.Fatalf("readIssuerIDs error = %q, want substring %q", err.Error(), want)
		}
	})
}
