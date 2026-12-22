package node

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"path/filepath"
	"time"

	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/fencetoken"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/gen/defs/events"
	"github.com/osmiadb/osmia/internal/node/internal/shardcommit"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/auth/internalcap"
	"github.com/osmiadb/osmia/internal/queryprocessor/authz"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
)

// AdminTokenFileName is the file name of the generated initial admin token
// inside the data directory.
const AdminTokenFileName = "admin-token"

var _ authz.UsageRecorder = (*Node)(nil)

var errAdminAlreadyActive = errors.New("active unscoped admin credential already exists")

// adminTokenPath wraps the filesystem path of <data-dir>/admin-token so logs
// record only the location and never the token value.
type adminTokenPath struct {
	path string
}

func (p adminTokenPath) IdentName() string { return p.path }

// RegisterCatalogObserver subscribes obs to deduplicated monotonic
// ids.CatalogVersion notifications when Meta applies catalog changes or
// installs a snapshot.
func (n *Node) RegisterCatalogObserver(obs authz.CatalogObserver) {
	n.catObservers.Register(obs)
}

// AuthSnapshot returns the most recent Meta auth catalog snapshot published
// after advancing the token usage tracker's prune watermark.
func (n *Node) AuthSnapshot() authz.Snapshot {
	return n.catObservers.LastSnapshot()
}

// RecordTokenUse records a static token usage timestamp in the node-local
// token usage tracker.
//
// Because the tracker enforces a monotonic catalogVersion prune watermark,
// callers must call RecordTokenUse(id, at) only for tokens obtained from a
// snapshot whose version has already passed Prune(ver, ...), such as the
// snapshot returned by AuthSnapshot or delivered to
// authz.CatalogObserver.OnCatalogApplied.
func (n *Node) RecordTokenUse(id ids.ObjectID, at time.Time) {
	n.tokenUsage.RecordTokenUse(id, at)
}

// BootstrapAdmin ensures at least one active unscoped admin credential exists
// when authEnabled is true, then publishes Meta's auth snapshot through
// pruneTokenUsage and registered catalog observers before returning.
//
// When configured is set, BootstrapAdmin replaces any existing reserved admin
// token without writing a file and returns an error on SHA-256 collision with
// any other token. Otherwise it generates a canonical static token, writes it
// atomically to <data-dir>/admin-token (0700 missing directories, 0600 file,
// temp + File.Sync + Rename + Dir.Sync even under --in-memory), commits the
// admin token record, and logs admin_token_created with the file path.
func (n *Node) BootstrapAdmin(ctx context.Context, authEnabled bool, configured opt.Val[fencetoken.BearerSecret]) error {
	if err := internalcap.Mint().Check(); err != nil {
		return err
	}
	if !authEnabled {
		return n.notifyMetaCatalog(n.meta)
	}
	v, err := n.meta.machine.Views().View()
	if err != nil {
		return fmt.Errorf("open meta catalog view to bootstrap admin token: %w", err)
	}
	rawVer := v.CatalogVersion()
	snap, rerr := n.loadMetaAuthSnapshot(rawVer, v.Scan)
	cerr := v.Close()
	if err := errors.Join(rerr, cerr); err != nil {
		return err
	}
	now := n.o.Clock.Now()
	if snap.HasActiveUnscopedAdmin(now) {
		n.notifyAuthObservers(snap, ids.CatalogVersion(rawVer), now)
		return nil
	}
	var (
		digest  authz.TokenDigest
		pathMsg *dberr.Msg
	)
	if secret, ok := configured.Get(); ok {
		sum, err := fencetoken.ParseStaticToken(secret.Raw())
		if err != nil {
			return fmt.Errorf("validate configured admin token: %w", err)
		}
		digest = authz.NewTokenDigest(sum)
	} else {
		if n.o.Dir == "" {
			return errors.New("cannot generate initial admin token: data directory is empty")
		}
		raw, _, err := fencetoken.GenerateStaticToken(rand.Reader)
		if err != nil {
			return fmt.Errorf("generate initial admin token: %w", err)
		}
		digest = authz.NewTokenDigest(sha256.Sum256([]byte(raw)))
		tokenPath := filepath.Join(n.o.Dir, AdminTokenFileName)
		if err := writeAdminTokenFile(n.o.FS, n.o.Dir, tokenPath, raw); err != nil {
			return err
		}
		pathMsg = new(dberr.Sprintf("%s", dberr.IdentOf(adminTokenPath{path: tokenPath})))
	}
	if err := n.commitAdminToken(ctx, digest, now); err != nil {
		if errors.Is(err, errAdminAlreadyActive) {
			return n.notifyMetaCatalog(n.meta)
		}
		return err
	}
	if err := n.notifyMetaCatalog(n.meta); err != nil {
		return err
	}
	if metaVer := n.meta.catalogVersion(); metaVer > 0 {
		if err := n.syncer.SyncAllTo(ctx, metaVer); err != nil {
			return err
		}
	}
	if n.o.Logger != nil {
		n.o.Logger.Log(ctx, events.AdminTokenCreated(pathMsg))
	}
	return nil
}

func (n *Node) commitAdminToken(ctx context.Context, digest authz.TokenDigest, now time.Time) error {
	adminName, err := authz.ParseTokenName("admin")
	if err != nil {
		return err
	}
	_, err = (shardcommit.Committer{
		Leading: func() (shardcommit.Leader, error) { return n.meta.leading() },
		Build: func(context.Context) (commitrequest.Request, error) {
			adj, err := n.meta.leading()
			if err != nil {
				return commitrequest.Request{}, err
			}
			v, err := n.meta.machine.Views().View()
			if err != nil {
				return commitrequest.Request{}, fmt.Errorf("open meta catalog view to commit admin token: %w", err)
			}
			lsn := v.LSN()
			rawVer := v.CatalogVersion()
			snap, serr := n.loadMetaAuthSnapshot(rawVer, v.Scan)
			if serr != nil {
				return commitrequest.Request{}, errors.Join(serr, v.Close())
			}
			if snap.HasActiveUnscopedAdmin(now) {
				if cerr := v.Close(); cerr != nil {
					return commitrequest.Request{}, cerr
				}
				return commitrequest.Request{}, errAdminAlreadyActive
			}
			var (
				existingID  ids.ObjectID
				existingRec catalog.TokenRecord
				hasExisting bool
			)
			tspan := catalog.TokenSpan()
			scanErr := v.Scan(tspan.Start, tspan.End, func(key, value []byte) error {
				id, err := catalog.DecodeTokenKey(key)
				if err != nil {
					return err
				}
				rec, err := catalog.DecodeTokenRecord(value)
				if err != nil {
					return err
				}
				if rec.Name.IsReservedAdmin() {
					existingID, existingRec, hasExisting = id, rec, true
				}
				return nil
			})
			hashKey := catalog.TokenHashKey(digest)
			hashVal, hasHash, herr := v.Get(hashKey)
			beforeBytes, berr := catalogBytes(v.Scan)
			cerr := v.Close()
			if err := errors.Join(scanErr, herr, berr, cerr); err != nil {
				return commitrequest.Request{}, err
			}
			if hasHash {
				hr, err := catalog.DecodeTokenHashRecord(hashVal)
				if err != nil {
					return commitrequest.Request{}, err
				}
				if !hasExisting || hr.TokenID != existingID {
					return commitrequest.Request{}, errors.New("the configured --admin-token sha256 digest is already used by another token")
				}
			}
			var (
				mutations []logentry.Mutation
				writes    []commitrequest.Range
				marks     []commitrequest.Mark
				after     = beforeBytes
			)
			if hasExisting {
				oldTokKey := catalog.TokenKey(existingID)
				oldTokBytes, err := catalog.EncodeTokenRecord(existingRec)
				if err != nil {
					return commitrequest.Request{}, err
				}
				updated := catalog.TokenRecord{
					Name:       adminName,
					Role:       authz.RoleAdmin(),
					Digest:     digest,
					CreatedAt:  now,
					ExpiresAt:  opt.None[time.Time](),
					Generation: existingRec.Generation + 1,
				}
				tokBytes, err := catalog.EncodeTokenRecord(updated)
				if err != nil {
					return commitrequest.Request{}, err
				}
				after += int64(len(tokBytes)) - int64(len(oldTokBytes))
				mutations = append(mutations, logentry.TablePut{Key: oldTokKey, Value: tokBytes})
				writes = append(writes, commitrequest.Point(oldTokKey))
				if existingRec.Digest != digest {
					oldHashKey := catalog.TokenHashKey(existingRec.Digest)
					oldHashBytes, err := catalog.EncodeTokenHashRecord(catalog.TokenHashRecord{TokenID: existingID})
					if err != nil {
						return commitrequest.Request{}, err
					}
					newHashBytes, err := catalog.EncodeTokenHashRecord(catalog.TokenHashRecord{TokenID: existingID})
					if err != nil {
						return commitrequest.Request{}, err
					}
					after += int64(len(newHashBytes)) - int64(len(oldHashBytes))
					mutations = append(mutations,
						logentry.TableDelete{Key: oldHashKey},
						logentry.TablePut{Key: hashKey, Value: newHashBytes},
					)
					writes = append(writes, commitrequest.Point(oldHashKey), commitrequest.Point(hashKey))
				}
			} else {
				rawID, err := adj.NewObjectID()
				if err != nil {
					return commitrequest.Request{}, err
				}
				id := ids.ObjectID(rawID)
				rec := catalog.TokenRecord{
					Name:       adminName,
					Role:       authz.RoleAdmin(),
					Digest:     digest,
					CreatedAt:  now,
					ExpiresAt:  opt.None[time.Time](),
					Generation: authz.TokenGeneration(1),
				}
				tokBytes, err := catalog.EncodeTokenRecord(rec)
				if err != nil {
					return commitrequest.Request{}, err
				}
				hashBytes, err := catalog.EncodeTokenHashRecord(catalog.TokenHashRecord{TokenID: id})
				if err != nil {
					return commitrequest.Request{}, err
				}
				after += int64(len(tokBytes)) + int64(len(hashBytes))
				tokKey := catalog.TokenKey(id)
				mutations = append(mutations,
					logentry.TablePut{Key: tokKey, Value: tokBytes},
					logentry.TablePut{Key: hashKey, Value: hashBytes},
				)
				writes = append(writes, commitrequest.Point(tokKey), commitrequest.Point(hashKey))
				marks = []commitrequest.Mark{{
					Key:    catalog.IDCounterKey(),
					Prefix: catalog.IDCounterPrefix(),
					Value:  commitrequest.HighestObjectID,
				}}
			}
			if err := catalog.CheckGrowth(beforeBytes, after); err != nil {
				return commitrequest.Request{}, err
			}
			rspan := catalog.RoleSpan()
			hspan := catalog.TokenHashSpan()
			return commitrequest.Request{
				Snapshot: lsn,
				Reads: []commitrequest.Range{
					{Lower: rspan.Start, Upper: rspan.End},
					{Lower: tspan.Start, Upper: tspan.End},
					{Lower: hspan.Start, Upper: hspan.End},
				},
				Writes:             writes,
				Mutations:          mutations,
				Marks:              marks,
				BaseCatalogVersion: ids.CatalogVersion(rawVer),
				CatalogChange:      opt.Some(commitrequest.CatalogChange{}),
			}, nil
		},
		Committed: func(ctx context.Context, ans commitrequest.Answer) error {
			select {
			case <-n.meta.machine.Views().Wait(ans.LSN):
				return nil
			case <-n.stopCh:
				return n.failureErr()
			case <-ctx.Done():
				return ctx.Err()
			}
		},
		Unknown:      shardcommit.UnknownErr,
		BeforeCommit: nil,
	}).CommitRetry(ctx, shardcommit.RetryLoop{
		OnAborted: func(ans commitrequest.Answer) (shardcommit.Outcome, error) {
			if ans.Err != nil {
				return shardcommit.Stop, ans.Err
			}
			return shardcommit.Again, nil
		},
		OnBuildAgain: func(context.Context, commitrequest.Answer) (shardcommit.Outcome, error) {
			return shardcommit.Again, nil
		},
	})
	return err
}

func catalogBytes(scan catalog.Scan) (int64, error) {
	var total int64
	for _, sp := range catalog.SizeSpans() {
		if err := scan(sp.Start, sp.End, func(_, value []byte) error {
			total += int64(len(value))
			return nil
		}); err != nil {
			return 0, err
		}
	}
	return total, nil
}

func writeAdminTokenFile(fsys vfs.FS, dir, path, raw string) error {
	if err := makeDataDir(fsys, dir); err != nil {
		return err
	}
	tmp := path + ".tmp"
	if err := fsys.Remove(tmp); err != nil && !errors.Is(err, fs.ErrNotExist) {
		return fmt.Errorf("remove stale admin token temp file %s: %w", tmp, err)
	}
	f, err := fsys.Create(tmp)
	if err != nil {
		return fmt.Errorf("create admin token temp file %s: %w", tmp, err)
	}
	werr := writeAllBytes(f, []byte(raw))
	serr := f.Sync()
	cerr := f.Close()
	if err := errors.Join(werr, serr, cerr); err != nil {
		_ = fsys.Remove(tmp)
		return fmt.Errorf("write and sync admin token temp file %s: %w", tmp, err)
	}
	if err := fsys.Rename(tmp, path); err != nil {
		_ = fsys.Remove(tmp)
		return fmt.Errorf("rename admin token temp file %s to %s: %w", tmp, path, err)
	}
	d, err := fsys.OpenDir(dir)
	if err != nil {
		return fmt.Errorf("open data directory %s to sync %s: %w", dir, path, err)
	}
	serr = d.Sync()
	cerr = d.Close()
	if err := errors.Join(serr, cerr); err != nil {
		return fmt.Errorf("sync data directory %s after writing %s: %w", dir, path, err)
	}
	return nil
}

func writeAllBytes(w io.Writer, b []byte) error {
	for len(b) > 0 {
		n, err := w.Write(b)
		if err != nil {
			return err
		}
		if n <= 0 {
			return io.ErrShortWrite
		}
		b = b[n:]
	}
	return nil
}

func (n *Node) loadMetaAuthSnapshot(ver logentry.LSN, scan catalog.Scan) (catalog.AuthSnapshot, error) {
	cv := n.catalogs.Take(ver)
	snap, err := cv.Auth(scan)
	n.catalogs.Release(cv)
	if err != nil {
		return catalog.AuthSnapshot{}, err
	}
	return snap.WithAuthEnabled(n.o.AuthEnabled), nil
}

func (n *Node) notifyMetaCatalog(sh *shardUnit) error {
	v, err := sh.machine.Views().View()
	if err != nil {
		return fmt.Errorf("open the catalog view of shard %q to notify auth catalog observers: %w", sh.id, err)
	}
	rawVer := v.CatalogVersion()
	snap, rerr := n.loadMetaAuthSnapshot(rawVer, v.Scan)
	cerr := v.Close()
	if err := errors.Join(rerr, cerr); err != nil {
		return err
	}
	n.notifyAuthObservers(snap, ids.CatalogVersion(rawVer), n.o.Clock.Now())
	return nil
}

func (n *Node) notifyAuthObservers(snap authz.Snapshot, ver ids.CatalogVersion, now time.Time) {
	// Advance token usage's monotonic catalog-version watermark before
	// observers can see ver and record usage for tokens introduced at ver.
	n.pruneTokenUsage(snap, ver)
	if ver == 0 {
		n.catObservers.Seed(snap)
		return
	}
	n.catObservers.Notify(snap, ver, now)
}

func (n *Node) pruneTokenUsage(snap authz.Snapshot, ver ids.CatalogVersion) {
	n.tokenUsage.Prune(ver, func(id ids.ObjectID) bool {
		_, ok := snap.TokenByID(id)
		return ok
	})
}
