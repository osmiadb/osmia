package queryprocessor

import (
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/format/shardmap"
	"github.com/osmiadb/osmia/internal/gen/defs/keys"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/queryprocessor/auth/internalcap"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/internal/tableproj"
)

func errorMessagesInChain(err error) []string {
	var out []string
	seen := map[error]bool{}
	expanded := map[error]bool{}
	var walk func(error)
	walk = func(cur error) {
		if cur == nil {
			return
		}
		if !seen[cur] {
			seen[cur] = true
			out = append(out, cur.Error())
		}
		if u := errors.Unwrap(cur); u != nil && !seen[u] {
			walk(u)
		}
		if m, ok := errors.AsType[multiError](cur); ok && !expanded[m] {
			expanded[m] = true
			for _, part := range m.Unwrap() {
				walk(part)
			}
		}
	}
	walk(err)
	return out
}

func assertUnreadableInternal(t *testing.T, err error, wantSubstrs ...string) {
	t.Helper()
	ue, ok := errors.AsType[*UnreadableJobStateError](err)
	if !ok {
		t.Fatalf("err = %T (%v), want *UnreadableJobStateError", err, err)
	}
	de, ok := errors.AsType[*dberr.Error](err)
	if !ok || de.Reason() != reasons.Internal {
		t.Fatalf("unwrap *dberr.Error = (%T, %v), want reasons.Internal", de, err)
	}
	msg := ue.Error()
	for _, want := range wantSubstrs {
		if !strings.Contains(msg, want) {
			t.Errorf("error message %q missing %q", msg, want)
		}
	}
}

func TestShardJobListersUnreadableCatalogBoundaries(t *testing.T) {
	type listerSpec struct {
		name string
		call func(c *JobCoordinator, ctx context.Context, shardID ids.ShardID) error
	}
	listers := []listerSpec{
		{
			name: "ListShardPendingDDL",
			call: func(c *JobCoordinator, ctx context.Context, shardID ids.ShardID) error {
				_, err := c.ListShardPendingDDL(ctx, shardID)
				return err
			},
		},
		{
			name: "ListShardCrossTenantDMLJobs",
			call: func(c *JobCoordinator, ctx context.Context, shardID ids.ShardID) error {
				_, err := c.ListShardCrossTenantDMLJobs(ctx, shardID)
				return err
			},
		},
	}

	modes := []struct {
		name string
		warm bool
	}{
		{name: "cold_rebuild", warm: false},
		{name: "incremental_delta", warm: true},
	}

	for _, mode := range modes {
		for _, ls := range listers {
			prefix := mode.name + "/" + ls.name + "/"
			setup := func(t *testing.T) (*Processor, *JobCoordinator) {
				t.Helper()
				l := newEnv(t, true).start(t, clock.NewVirtual(clock.Real{}))
				batch(t, l, step("CREATE TABLE base_t (id INT64, PRIMARY KEY (id))"))
				c := NewJobCoordinator(l)
				if mode.warm {
					if err := ls.call(c, t.Context(), shardmap.GlobalID); err != nil {
						t.Fatalf("warm %s: %v", ls.name, err)
					}
				}
				return l, c
			}

			t.Run(prefix+"a_corrupt_named_0x08_table", func(t *testing.T) {
				l, c := setup(t)
				tblID := tableIDOf(t, l, "base_t")
				commitDirectKV(t, l, logentry.TablePut{Key: keyspace.DescriptorKey(tblID), Value: []byte{0xff}})
				err := ls.call(c, t.Context(), shardmap.GlobalID)
				assertUnreadableInternal(t, err, "descriptor", formatUint64(uint64(tblID)), "global")
			})

			t.Run(prefix+"a2_corrupt_kind_table_inner_0x08_payload", func(t *testing.T) {
				l, c := setup(t)
				tblID := tableIDOf(t, l, "base_t")
				bad := []byte{0x12, 0x01, 0xff}
				if k, err := catalog.PeekDescriptorKind(bad); err != nil || k != catalog.KindTable {
					t.Fatalf("PeekDescriptorKind = (%v, %v), want (KindTable, nil)", k, err)
				}
				if _, err := catalog.DecodeDescriptor(tblID, bad); err == nil {
					t.Fatal("DecodeDescriptor succeeded on malformed KindTable payload")
				}
				commitDirectKV(t, l, logentry.TablePut{Key: keyspace.DescriptorKey(tblID), Value: bad})
				err := ls.call(c, t.Context(), shardmap.GlobalID)
				assertUnreadableInternal(t, err, "descriptor", formatUint64(uint64(tblID)), "global")
			})

			t.Run(prefix+"b_corrupt_unnamed_0x08_table", func(t *testing.T) {
				l, c := setup(t)
				unnamedID := ids.ObjectID(987654)
				commitDirectKV(t, l, logentry.TablePut{Key: keyspace.DescriptorKey(unnamedID), Value: []byte{0xff}})
				err := ls.call(c, t.Context(), shardmap.GlobalID)
				assertUnreadableInternal(t, err, "descriptor", formatUint64(uint64(unnamedID)), "global")
			})

			t.Run(prefix+"c_corrupt_0x08_key", func(t *testing.T) {
				l, c := setup(t)
				badKey := append([]byte(nil), keys.Descriptor.Tag()...)
				badKey = append(badKey, 0x01, 0x02)
				commitDirectKV(t, l, logentry.TablePut{Key: badKey, Value: []byte{0x01}})
				err := ls.call(c, t.Context(), shardmap.GlobalID)
				assertUnreadableInternal(t, err, "descriptor", "global")
			})

			t.Run(prefix+"c_corrupt_0x09_key", func(t *testing.T) {
				l, c := setup(t)
				badKey := append([]byte(nil), keys.Name.Tag()...)
				badKey = append(badKey, 0x01, 0x02)
				commitDirectKV(t, l, logentry.TablePut{Key: badKey, Value: []byte{0x01}})
				err := ls.call(c, t.Context(), shardmap.GlobalID)
				assertUnreadableInternal(t, err, "name", "global")
			})

			t.Run(prefix+"d_corrupt_0x09_value", func(t *testing.T) {
				l, c := setup(t)
				commitDirectKV(t, l, logentry.TablePut{Key: catalog.NameKey(catalog.PublicID, "badval_obj"), Value: []byte{0xff, 0x01}})
				err := ls.call(c, t.Context(), shardmap.GlobalID)
				assertUnreadableInternal(t, err, "name", formatUint64(uint64(catalog.PublicID)), "public.badval_obj", "global")
			})

			t.Run(prefix+"e_missing_0x08_for_live_0x09_table_name", func(t *testing.T) {
				l, c := setup(t)
				missingID := ids.ObjectID(777777)
				val, err := catalog.EncodeNameTarget(catalog.NameTarget{Kind: catalog.KindTable, ID: missingID})
				if err != nil {
					t.Fatal(err)
				}
				commitDirectKV(t, l, logentry.TablePut{Key: catalog.NameKey(catalog.PublicID, "orphan_tbl"), Value: val})
				err = ls.call(c, t.Context(), shardmap.GlobalID)
				assertUnreadableInternal(t, err, "descriptor", formatUint64(uint64(missingID)), "global")
			})

			t.Run(prefix+"f_invalid_0x09_object_name_leaks_no_bytes", func(t *testing.T) {
				l, c := setup(t)
				const badName = "BAD!OBJ_SECRET_99"
				val, err := catalog.EncodeNameTarget(catalog.NameTarget{Kind: catalog.KindTable, ID: 888001})
				if err != nil {
					t.Fatal(err)
				}
				commitDirectKV(t, l, logentry.TablePut{Key: catalog.NameKey(catalog.PublicID, badName), Value: val})
				err = ls.call(c, t.Context(), shardmap.GlobalID)
				assertUnreadableInternal(t, err, "name", formatUint64(uint64(catalog.PublicID)), "global")
				for _, m := range errorMessagesInChain(err) {
					if strings.Contains(m, badName) || strings.Contains(m, "SECRET") || strings.Contains(m, "BAD!") {
						t.Fatalf("error chain leaked rejected object name in %q", m)
					}
				}
			})

			t.Run(prefix+"f_invalid_0x09_schema_name_leaks_no_bytes", func(t *testing.T) {
				l, c := setup(t)
				const badSchema = "BAD!SCHEMA_SECRET_42"
				val, err := catalog.EncodeNameTarget(catalog.NameTarget{Kind: catalog.KindNamespace, ID: 888002})
				if err != nil {
					t.Fatal(err)
				}
				commitDirectKV(t, l, logentry.TablePut{Key: catalog.NameKey(catalog.NoNamespace, badSchema), Value: val})
				err = ls.call(c, t.Context(), shardmap.GlobalID)
				assertUnreadableInternal(t, err, "name", formatUint64(uint64(catalog.NoNamespace)), "global")
				for _, m := range errorMessagesInChain(err) {
					if strings.Contains(m, badSchema) || strings.Contains(m, "SECRET") || strings.Contains(m, "BAD!") {
						t.Fatalf("error chain leaked rejected schema name in %q", m)
					}
				}
			})
		}
	}

	t.Run("ttl_lister_returns_tableproj_read_error_directly", func(t *testing.T) {
		l := newEnv(t, true).start(t, clock.NewVirtual(clock.Real{}))
		batch(t, l, step("CREATE TABLE ttl_bad (id INT64, exp TIMESTAMP, PRIMARY KEY (id)) SET ttl = exp"))
		tblID := tableIDOf(t, l, "ttl_bad")
		commitDirectKV(t, l, logentry.TablePut{Key: keyspace.DescriptorKey(tblID), Value: []byte{0xff}})
		_, err := NewJobCoordinator(l).ListShardTTLTables(t.Context(), shardmap.GlobalID)
		if isUnreadable(err) {
			t.Fatalf("ListShardTTLTables wrapped ReadError as *UnreadableJobStateError: %v", err)
		}
		if _, ok := errors.AsType[tableproj.UnreadableDescriptor](err); !ok {
			t.Fatalf("ListShardTTLTables err = %T (%v), want tableproj.UnreadableDescriptor", err, err)
		}
	})

	t.Run("ctx_and_storage_errors_never_wrap_as_unreadable", func(t *testing.T) {
		scanBoom := errors.New("scan boom")
		getBoom := errors.New("get boom")
		closeBoom := errors.New("close boom")

		for _, ls := range listers {
			t.Run(ls.name+"/cold_scan_err", func(t *testing.T) {
				l := newEnv(t, true).start(t, clock.NewVirtual(clock.Real{}))
				c := NewJobCoordinator(l)
				l.storage = &hookListStorage{Storage: l.storage, scanErr: scanBoom}
				err := ls.call(c, t.Context(), shardmap.GlobalID)
				if !errors.Is(err, scanBoom) || isUnreadable(err) {
					t.Fatalf("got %T (%v), want raw scan error", err, err)
				}
			})

			t.Run(ls.name+"/delta_get_err", func(t *testing.T) {
				l := newEnv(t, true).start(t, clock.NewVirtual(clock.Real{}))
				batch(t, l, step("CREATE TABLE a (id INT64, PRIMARY KEY (id))"))
				c := NewJobCoordinator(l)
				if err := ls.call(c, t.Context(), shardmap.GlobalID); err != nil {
					t.Fatalf("warm: %v", err)
				}
				batch(t, l, step("CREATE TABLE b (id INT64, PRIMARY KEY (id))"))
				l.storage = &hookListStorage{Storage: l.storage, getErr: getBoom}
				err := ls.call(c, t.Context(), shardmap.GlobalID)
				if !errors.Is(err, getBoom) || isUnreadable(err) {
					t.Fatalf("got %T (%v), want raw get error", err, err)
				}
			})

			t.Run(ls.name+"/close_err_on_clean_read", func(t *testing.T) {
				l := newEnv(t, true).start(t, clock.NewVirtual(clock.Real{}))
				batch(t, l, step("CREATE TABLE a (id INT64, PRIMARY KEY (id))"))
				c := NewJobCoordinator(l)
				l.storage = &hookListStorage{Storage: l.storage, closeErr: closeBoom, closeErrOnlyAfterScan: true}
				err := ls.call(c, t.Context(), shardmap.GlobalID)
				if !errors.Is(err, closeBoom) || isUnreadable(err) {
					t.Fatalf("got %T (%v), want raw close error", err, err)
				}
			})

			t.Run(ls.name+"/close_err_stays_outside_unreadable_wrapper", func(t *testing.T) {
				l := newEnv(t, true).start(t, clock.NewVirtual(clock.Real{}))
				batch(t, l, step("CREATE TABLE a (id INT64, PRIMARY KEY (id))"))
				tblID := tableIDOf(t, l, "a")
				commitDirectKV(t, l, logentry.TablePut{Key: keyspace.DescriptorKey(tblID), Value: []byte{0xff}})
				c := NewJobCoordinator(l)
				l.storage = &hookListStorage{Storage: l.storage, closeErr: closeBoom, closeErrOnlyAfterScan: true}
				err := ls.call(c, t.Context(), shardmap.GlobalID)
				assertUnreadableInternal(t, err, "descriptor", formatUint64(uint64(tblID)))
				ue, _ := errors.AsType[*UnreadableJobStateError](err)
				if !errors.Is(err, closeBoom) {
					t.Fatalf("close error dropped from returned error: %v", err)
				}
				for _, m := range errorMessagesInChain(ue) {
					if strings.Contains(m, closeBoom.Error()) {
						t.Fatalf("close error leaked inside *UnreadableJobStateError chain: %q", m)
					}
				}
			})

			t.Run(ls.name+"/mid_delta_ctx_cancel", func(t *testing.T) {
				l := newEnv(t, true).start(t, clock.NewVirtual(clock.Real{}))
				batch(t, l, step("CREATE TABLE a (id INT64, PRIMARY KEY (id))"))
				c := NewJobCoordinator(l)
				if err := ls.call(c, t.Context(), shardmap.GlobalID); err != nil {
					t.Fatalf("warm: %v", err)
				}
				batch(t, l, step("CREATE TABLE b (id INT64, PRIMARY KEY (id))"))
				ctx, cancel := context.WithCancel(t.Context())
				defer cancel()
				l.storage = &hookListStorage{Storage: l.storage, onGet: func([]byte) { cancel() }}
				err := ls.call(c, ctx, shardmap.GlobalID)
				if !errors.Is(err, context.Canceled) || isUnreadable(err) {
					t.Fatalf("got %T (%v), want context.Canceled unwrapped", err, err)
				}
			})
		}

		t.Run("ListShardPendingDDL/close_err_clears_candidate_tasks", func(t *testing.T) {
			l := newEnv(t, true).start(t, clock.NewVirtual(clock.Real{}))
			batch(t, l,
				step("CREATE QUEUE close_q (id INT64, body STRING)"),
				step("CREATE TABLE close_pd (id INT64, body STRING, PRIMARY KEY (id))"),
			)
			if _, _, err := l.StartJob(t.Context(), StartJobRequest{
				SQL: "START JOB ALTER TABLE close_pd ADD ON DELETE h_close EMIT INTO close_q (id, body) VALUES (id, body)",
				Cap: internalcap.MintLoopbackJob(),
			}, nil); err != nil {
				t.Fatalf("StartJob ADD ON DELETE: %v", err)
			}
			c := NewJobCoordinator(l)
			warmTasks, err := c.ListShardPendingDDL(t.Context(), shardmap.GlobalID)
			if err != nil || len(warmTasks) != 1 {
				t.Fatalf("warm ListShardPendingDDL = (%d tasks, %v), want 1 task", len(warmTasks), err)
			}
			l.storage = &hookListStorage{Storage: l.storage, closeErr: closeBoom}
			tasks, err := c.ListShardPendingDDL(t.Context(), shardmap.GlobalID)
			if !errors.Is(err, closeBoom) || isUnreadable(err) || tasks != nil {
				t.Fatalf("ListShardPendingDDL = (%d tasks, nil=%v, %v), want nil tasks and raw close error", len(tasks), tasks == nil, err)
			}
		})

		t.Run("ListShardCrossTenantDMLJobs/close_err_clears_candidate_tasks", func(t *testing.T) {
			l := newEnv(t, true).start(t, clock.NewVirtual(clock.Real{}))
			batch(t, l,
				step("CREATE TENANT TYPE IF NOT EXISTS tk_string AS STRING"),
				step("CREATE TABLE close_ct (tn tk_string, id INT64, v INT64, PRIMARY KEY (id)) TENANT KEY (tn)"),
			)
			tn, _ := tkString(l, "t1")
			if _, err := l.ExecuteTx(t.Context(), tn, []Step{
				step("INSERT INTO close_ct (id, v) VALUES (1, 1)"),
			}, nil, nil); err != nil {
				t.Fatal(err)
			}
			if _, _, err := l.StartJob(t.Context(), StartJobRequest{
				SQL: "START JOB CROSS TENANT UPDATE close_ct SET v = 2",
				Cap: internalcap.MintLoopbackJob(),
			}, nil); err != nil {
				t.Fatalf("StartJob CROSS TENANT UPDATE: %v", err)
			}
			c := NewJobCoordinator(l)
			warmTasks, err := c.ListShardCrossTenantDMLJobs(t.Context(), shardmap.GlobalID)
			if err != nil || len(warmTasks) != 1 {
				t.Fatalf("warm ListShardCrossTenantDMLJobs = (%d tasks, %v), want 1 task", len(warmTasks), err)
			}
			// shardMapOf opens and closes an earlier view via Get without scanning;
			// closeErrOnlyAfterScan fails the view returned by CrossTenantDMLTables
			// after scanJobProgressOnView has run.
			l.storage = &hookListStorage{Storage: l.storage, closeErr: closeBoom, closeErrOnlyAfterScan: true}
			tasks, err := c.ListShardCrossTenantDMLJobs(t.Context(), shardmap.GlobalID)
			if !errors.Is(err, closeBoom) || isUnreadable(err) || tasks != nil {
				t.Fatalf("ListShardCrossTenantDMLJobs = (%d tasks, nil=%v, %v), want nil tasks and raw close error", len(tasks), tasks == nil, err)
			}
		})
	})
}
