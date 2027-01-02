package backup

import (
	"bytes"
	"path/filepath"
	"testing"
	"time"

	"github.com/osmiadb/osmia/internal/background"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/format/shardmap"
	"github.com/osmiadb/osmia/internal/format/stamp"
	"github.com/osmiadb/osmia/internal/gen/defs/keys"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/storage/kv"
	"github.com/osmiadb/osmia/internal/storage/statemachine"
)

func TestClearedOnCloneAndAuthClearMutations(t *testing.T) {
	wantCleared := map[keys.Kind]bool{
		keys.Token:     true,
		keys.Issuer:    true,
		keys.TokenHash: true,
	}
	for _, k := range keys.Kinds() {
		if got := clearedOnClone.Get(k); got != wantCleared[k] {
			t.Errorf("clearedOnClone.Get(%s) = %v, want %v", k.Name(), got, wantCleared[k])
		}
	}

	wantMuts := []logentry.TableDeleteRange{
		{Lower: []byte{0x0f}, Upper: []byte{0x10}},
		{Lower: []byte{0x10}, Upper: []byte{0x11}},
		{Lower: []byte{0x11}, Upper: []byte{0x12}},
	}
	gotMuts := authClearMutations()
	if len(gotMuts) != len(wantMuts) {
		t.Fatalf("len(authClearMutations()) = %d, want %d: %+v", len(gotMuts), len(wantMuts), gotMuts)
	}
	for i, want := range wantMuts {
		got, ok := gotMuts[i].(logentry.TableDeleteRange)
		if !ok {
			t.Fatalf("authClearMutations()[%d] has type %T, want logentry.TableDeleteRange", i, gotMuts[i])
		}
		if !bytes.Equal(got.Lower, want.Lower) || !bytes.Equal(got.Upper, want.Upper) {
			t.Errorf("authClearMutations()[%d] = [%x, %x), want [%x, %x)", i, got.Lower, got.Upper, want.Lower, want.Upper)
		}
	}
}

func TestApplyPreStartFixupAuthClearingByMode(t *testing.T) {
	oldID, _ := ids.ParseDatabaseID("019512ef-0000-7000-8000-000000000601")
	newID, _ := ids.ParseDatabaseID("019512ef-0000-7000-8000-000000000602")
	newHistory := testHistoryFromDBID(t, newID, 2)
	wantNewDBID := newHistory.Bytes()
	tBase := time.Date(2026, 4, 1, 0, 0, 0, 0, time.UTC)
	fixed := fixupFixedClock{now: tBase.Add(5 * time.Minute)}
	pausedAt := ids.EpochMicrosOf(tBase.Add(time.Minute))

	initialCtrl, err := catalog.EncodeControlState(catalog.ControlState{
		OutboxPaused:     true,
		BackgroundPaused: false,
	})
	if err != nil {
		t.Fatal(err)
	}

	roleKey := append(keys.Role.Tag(), 0x01)
	grantKey := append(keys.Grant.Tag(), 0x01)
	tokenKey := append(keys.Token.Tag(), 0x01)
	issuerKey := append(keys.Issuer.Tag(), 0x01)
	hashKey := append(keys.TokenHash.Tag(), 0x01)

	shardFixtures := []struct {
		name string
		key  []byte
		val  []byte
		auth bool
	}{
		{"role", roleKey, []byte("role-val"), false},
		{"grant", grantKey, []byte("grant-val"), false},
		{"token", tokenKey, []byte("token-val"), true},
		{"issuer", issuerKey, []byte("issuer-val"), true},
		{"token_hash", hashKey, []byte("hash-val"), true},
	}

	s1 := shardmap.DataShardID(1)
	s2 := shardmap.DataShardID(2)
	allShards := []ids.ShardID{shardmap.MetaID, shardmap.GlobalID, s1, s2}
	byShard := make(map[ids.ShardID][]logentry.Mutation, len(allShards))
	for _, sid := range allShards {
		var muts []logentry.Mutation
		if sid == shardmap.MetaID {
			muts = append(muts, logentry.TablePut{Key: keyspace.ControlStateKey(), Value: initialCtrl})
		}
		for _, fx := range shardFixtures {
			muts = append(muts, logentry.TablePut{Key: fx.key, Value: fx.val})
		}
		byShard[sid] = muts
	}

	modes := []struct {
		name         string
		mode         FixupMode
		wantAuthKept bool
		wantBgPaused bool
		wantPausedAt opt.Val[ids.EpochMicros]
		wantDataLSN  logentry.LSN
	}{
		{
			name:         "restore",
			mode:         FixupRestore{PausedAt: pausedAt},
			wantAuthKept: true,
			wantBgPaused: true,
			wantPausedAt: opt.Some(pausedAt),
			wantDataLSN:  1,
		},
		{
			name:         "clone",
			mode:         FixupClone{PausedAt: pausedAt},
			wantAuthKept: false,
			wantBgPaused: true,
			wantPausedAt: opt.Some(pausedAt),
			wantDataLSN:  2,
		},
	}

	for _, tc := range modes {
		t.Run(tc.name, func(t *testing.T) {
			mem, _ := stageFourShardDB(t, oldID, tBase, byShard)
			srcKey := readMetaSigningKeyBytes(t, mem, "/stage/shards/meta")
			if _, err := ApplyPreStartFixup(mem, "/stage", allShards, newHistory, tc.mode, fixed); err != nil {
				t.Fatalf("ApplyPreStartFixup: %v", err)
			}

			ex := background.New(background.Options{Clock: fixed, Stepped: true})
			defer func() {
				if err := ex.Close(); err != nil {
					t.Fatal(err)
				}
			}()

			for _, sid := range allShards {
				isMeta := sid == shardmap.MetaID
				m, err := statemachine.Open(mem, filepath.Join("/stage/shards", string(sid)), statemachine.Options{
					CatalogOnly: isMeta,
					Tables:      kv.Options{Clock: fixed, Executor: ex},
				})
				if err != nil {
					t.Fatalf("open shard %q: %v", sid, err)
				}
				if !isMeta && m.AppliedLSN() != tc.wantDataLSN {
					t.Errorf("shard %q AppliedLSN = %d, want %d", sid, m.AppliedLSN(), tc.wantDataLSN)
				}
				v, err := m.Views().View()
				if err != nil {
					_ = m.Close()
					t.Fatalf("view shard %q: %v", sid, err)
				}

				for _, fx := range shardFixtures {
					got, found, gerr := v.Get(fx.key)
					if gerr != nil {
						t.Errorf("shard %q get %s: %v", sid, fx.name, gerr)
						continue
					}
					wantPresent := !fx.auth || tc.wantAuthKept
					if found != wantPresent {
						t.Errorf("shard %q %s present = %v, want %v", sid, fx.name, found, wantPresent)
						continue
					}
					if wantPresent && !bytes.Equal(got, fx.val) {
						t.Errorf("shard %q %s = %q, want %q", sid, fx.name, got, fx.val)
					}
				}

				if isMeta {
					rawDB, found, gerr := v.Get(keyspace.DatabaseIdKey())
					if gerr != nil || !found || !bytes.Equal(rawDB, wantNewDBID[:]) {
						t.Errorf("meta database_id = (%x, %v, %v), want %x", rawDB, found, gerr, wantNewDBID)
					}
					rawSig, foundSig, sigErr := v.Get(keyspace.StampSigningKeyKey())
					if sigErr != nil || !foundSig {
						t.Errorf("meta stamp_signing_key = (found=%v, err=%v), want present", foundSig, sigErr)
					} else if _, derr := stamp.DecodeSigningKey(rawSig); derr != nil {
						t.Errorf("meta stamp_signing_key invalid: %v", derr)
					} else if bytes.Equal(rawSig, srcKey[:]) {
						t.Error("meta stamp_signing_key was not rotated")
					}
					ctrl, cerr := catalog.Get(v.Get).ControlState()
					if cerr != nil {
						t.Errorf("meta control_state: %v", cerr)
					} else {
						if !ctrl.OutboxPaused {
							t.Errorf("meta control_state.OutboxPaused = false, want true")
						}
						if ctrl.BackgroundPaused != tc.wantBgPaused {
							t.Errorf("meta control_state.BackgroundPaused = %v, want %v", ctrl.BackgroundPaused, tc.wantBgPaused)
						}
						if ctrl.BackgroundPausedAtMicros != tc.wantPausedAt {
							t.Errorf("meta control_state.BackgroundPausedAtMicros = %+v, want %+v", ctrl.BackgroundPausedAtMicros, tc.wantPausedAt)
						}
					}
				}

				if err := v.Close(); err != nil {
					_ = m.Close()
					t.Fatal(err)
				}
				if err := m.Close(); err != nil {
					t.Fatal(err)
				}
			}
		})
	}

	// When the archive already has background_paused = true, both FixupRestore
	// and FixupClone preserve the archived BackgroundPausedAtMicros.
	t.Run("preserves_archived_paused_at", func(t *testing.T) {
		earlier := ids.EpochMicrosOf(tBase.Add(-time.Hour))
		pausedCtrl, err := catalog.EncodeControlState(catalog.ControlState{
			OutboxPaused:             true,
			BackgroundPaused:         true,
			BackgroundPausedAtMicros: opt.Some(earlier),
		})
		if err != nil {
			t.Fatal(err)
		}
		for _, tc := range []struct {
			name string
			mode FixupMode
		}{
			{name: "restore", mode: FixupRestore{PausedAt: pausedAt}},
			{name: "clone", mode: FixupClone{PausedAt: pausedAt}},
		} {
			t.Run(tc.name, func(t *testing.T) {
				mem, _ := stageFourShardDB(t, oldID, tBase, map[ids.ShardID][]logentry.Mutation{
					shardmap.MetaID: {logentry.TablePut{Key: keyspace.ControlStateKey(), Value: pausedCtrl}},
				})
				if _, err := ApplyPreStartFixup(mem, "/stage", allShards, newHistory, tc.mode, fixed); err != nil {
					t.Fatalf("ApplyPreStartFixup: %v", err)
				}
				ex := background.New(background.Options{Clock: fixed, Stepped: true})
				defer func() { _ = ex.Close() }()
				m, err := statemachine.Open(mem, "/stage/shards/meta", statemachine.Options{
					CatalogOnly: true,
					Tables:      kv.Options{Clock: fixed, Executor: ex},
				})
				if err != nil {
					t.Fatal(err)
				}
				v, err := m.Views().View()
				if err != nil {
					_ = m.Close()
					t.Fatal(err)
				}
				ctrl, cerr := catalog.Get(v.Get).ControlState()
				_ = v.Close()
				_ = m.Close()
				if cerr != nil {
					t.Fatal(cerr)
				}
				if !ctrl.OutboxPaused || !ctrl.BackgroundPaused || ctrl.BackgroundPausedAtMicros != opt.Some(earlier) {
					t.Fatalf("control_state = %+v, want OutboxPaused=true BackgroundPaused=true BackgroundPausedAtMicros=%d", ctrl, earlier)
				}
			})
		}
	})
}
