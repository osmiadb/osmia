package node

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"log/slog"
	"path/filepath"
	"time"

	"github.com/osmiadb/osmia/internal/background"
	"github.com/osmiadb/osmia/internal/backup"
	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/fencetoken"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/gen/defs/events"
	"github.com/osmiadb/osmia/internal/gen/defs/serverexitcodes"
	"github.com/osmiadb/osmia/internal/logging"
	"github.com/osmiadb/osmia/internal/node/internal/atomicfile"
	"github.com/osmiadb/osmia/internal/node/internal/shardcommit"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/process/halt"
	"github.com/osmiadb/osmia/internal/queryprocessor/auth"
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
// after advancing the token usage tracker's prune watermark, and whether one
// has been published.
func (n *Node) AuthSnapshot() (authz.Snapshot, bool) {
	return n.catObservers.LastSnapshot()
}

// IssuerKeys returns the node-local JWKS key source used for JWT verification.
func (n *Node) IssuerKeys() auth.IssuerKeySource {
	if n.jwks == nil {
		return nil
	}
	return n.jwks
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
// when n.o.AuthEnabled is true, then publishes Meta's auth snapshot after
// pruning token usage and notifying registered catalog observers before
// returning.
//
// When configured is set, BootstrapAdmin replaces any existing reserved admin
// token without writing a file and returns an error on SHA-256 collision with
// any other token. Otherwise it generates a canonical static token, writes it
// atomically to <data-dir>/admin-token (0700 missing directories, 0600 file,
// temp + File.Sync + Rename + Dir.Sync even under --in-memory), commits the
// admin token record, and logs admin_token_created with the file path.
func (n *Node) BootstrapAdmin(ctx context.Context, configured opt.Val[fencetoken.StaticDigest]) error {
	if !n.o.AuthEnabled {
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
	if parsed, ok := configured.Get(); ok {
		digest = authz.NewTokenDigest(parsed.Sum())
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
	lsn, err := n.commitAdminToken(ctx, digest, now, adminBootstrap, nil)
	if err != nil {
		if errors.Is(err, errAdminAlreadyActive) {
			return n.notifyMetaCatalog(n.meta)
		}
		return err
	}
	if err := n.waitShardAppliedLSN(ctx, n.meta, lsn); err != nil {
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

type adminCommitPolicy uint8

const (
	adminBootstrap adminCommitPolicy = iota
	adminForceRotate
)

// CreateAdminToken rotates the reserved admin token offline in dir and returns
// the path of <dir>/admin-token (never the raw token value).
//
// dir and <dir>/wal must already exist as directories, so CreateAdminToken
// never creates missing directories. Before opening the node, it checks the
// data directory's backup record through backup.RecordStore without contacting
// any destination; if the directory owns a backup destination, it sets
// Options.RetainWALUntilShipped so no closed WAL segment is reclaimed, and if
// the record cannot be read or decoded, it fails without opening the node. It
// opens the node under a stepped background executor so WAL replay stages run
// while zero autonomous or
// maintenance tasks fire, writes and syncs <dir>/admin-token.tmp (0600)
// before committing the catalog replacement (new token_id, generation 1),
// prunes the retired token_id from token usage, closes the node and executor
// with a checkpoint, and then atomically renames admin-token.tmp to
// admin-token and syncs dir. On any error before the final rename, it removes
// admin-token.tmp. Once the catalog replacement commits, any error during
// waiting for apply, observer notification, closing, renaming, or syncing dir
// wraps the cause to state that the admin token was replaced, the old token no
// longer works, and osmia create-admin-token must be run again.
func CreateAdminToken(ctx context.Context, fsys vfs.FS, dir string, clk clock.Clock) (string, error) {
	if fsys == nil {
		return "", errors.New("create admin token: filesystem is nil")
	}
	if clk == nil {
		return "", errors.New("create admin token: clock is nil")
	}
	if dir == "" {
		return "", errors.New("create admin token: data directory is empty")
	}
	if err := checkExistingDir(fsys, dir, "data directory"); err != nil {
		return "", err
	}
	if err := backup.CheckDataDirReady(fsys, dir); err != nil {
		return "", err
	}
	hasDB, err := HasDatabase(fsys, dir)
	if err != nil {
		return "", err
	}
	records := backup.NewRecordStore(backup.NewFileRecord(fsys, dir))
	if !hasDB {
		hasOpen, err := records.HasOpenStart()
		if err != nil {
			return "", fmt.Errorf("create admin token: %w", err)
		}
		if hasOpen {
			return "", backup.OpenStartWithoutDestinationError()
		}
	}
	walDir := filepath.Join(dir, WALDir)
	if err := checkExistingDir(fsys, walDir, "WAL directory"); err != nil {
		return "", err
	}
	hasBackup, err := records.HasDestination()
	if err != nil {
		return "", fmt.Errorf("create admin token: %w", err)
	}
	h := halt.New(logging.New(io.Discard, slog.LevelError), func(int) {})
	ex := background.New(background.Options{Clock: clk, Stepped: true})
	n, err := Open(Options{
		FS:                    fsys,
		Dir:                   dir,
		Clock:                 clk,
		Stop:                  h.Stop,
		Executor:              ex,
		AuthEnabled:           true,
		RetainWALUntilShipped: hasBackup,
	})
	if err != nil {
		err = errors.Join(err, ex.Close())
		_ = h.End()
		return "", err
	}
	closeAll := func(checkpoint bool) error {
		cerr := errors.Join(n.Close(context.WithoutCancel(ctx), checkpoint), ex.Close())
		if code := h.End(); code != serverexitcodes.Code0 && cerr == nil {
			cerr = errors.New("fatal storage failure while rotating admin token")
		}
		return cerr
	}
	if _, err := n.Lead(ctx); err != nil {
		return "", errors.Join(err, closeAll(false))
	}
	raw, _, err := fencetoken.GenerateStaticToken(rand.Reader)
	if err != nil {
		return "", errors.Join(fmt.Errorf("generate admin token: %w", err), closeAll(false))
	}
	digest := authz.NewTokenDigest(sha256.Sum256([]byte(raw)))
	tokenPath := filepath.Join(dir, AdminTokenFileName)
	tmpPath := tokenPath + ".tmp"
	if err := atomicfile.WriteTemp(fsys, tokenPath, []byte(raw)); err != nil {
		return "", errors.Join(err, closeAll(false))
	}
	removeTemp := func(cause error) error {
		if rerr := fsys.Remove(tmpPath); rerr != nil && !errors.Is(rerr, fs.ErrNotExist) {
			return errors.Join(cause, fmt.Errorf("remove temp file %s: %w", tmpPath, rerr))
		}
		return cause
	}
	lsn, err := n.commitAdminToken(ctx, digest, clk.Now(), adminForceRotate, nil)
	if err != nil {
		return "", removeTemp(errors.Join(err, closeAll(false)))
	}
	if err := n.finishAdminTokenRotation(ctx, fsys, dir, tokenPath, lsn, closeAll, removeTemp); err != nil {
		return "", err
	}
	return tokenPath, nil
}

// finishAdminTokenRotation runs every step after the catalog replacement has
// durably committed at lsn and wraps any error once with
// wrapAdminTokenReplaced.
func (n *Node) finishAdminTokenRotation(
	ctx context.Context,
	fsys vfs.FS,
	dir, tokenPath string,
	lsn logentry.LSN,
	closeAll func(checkpoint bool) error,
	removeTemp func(error) error,
) error {
	run := func() error {
		if err := n.waitShardAppliedLSN(ctx, n.meta, lsn); err != nil {
			return removeTemp(errors.Join(err, closeAll(false)))
		}
		if err := n.notifyMetaCatalog(n.meta); err != nil {
			return removeTemp(errors.Join(err, closeAll(false)))
		}
		if err := closeAll(true); err != nil {
			return removeTemp(err)
		}
		return atomicfile.CommitTemp(fsys, dir, tokenPath)
	}
	if err := run(); err != nil {
		return wrapAdminTokenReplaced(err)
	}
	return nil
}

func wrapAdminTokenReplaced(err error) error {
	return fmt.Errorf("the admin token was replaced, and the old token no longer works; run osmia create-admin-token again: %w", err)
}

func checkExistingDir(fsys vfs.FS, path, label string) error {
	info, err := fsys.Stat(path)
	if err != nil {
		return fmt.Errorf("check %s %s: %w", label, path, err)
	}
	if !info.IsDir() {
		return fmt.Errorf("%s %s is not a directory", label, path)
	}
	return nil
}

func (n *Node) commitAdminToken(ctx context.Context, digest authz.TokenDigest, now time.Time, policy adminCommitPolicy, beforeCommit func(*commitrequest.Request)) (logentry.LSN, error) {
	adminName, err := authz.ParseTokenName("admin")
	if err != nil {
		return 0, err
	}
	ans, err := (shardcommit.Committer{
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
			if policy == adminBootstrap {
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
			var (
				oldHashVal []byte
				hasOldHash bool
				oherr      error
			)
			if hasExisting && policy == adminForceRotate {
				oldHashVal, hasOldHash, oherr = v.Get(catalog.TokenHashKey(existingRec.Digest))
			}
			beforeBytes, berr := catalog.Scan(v.Scan).Bytes()
			cerr := v.Close()
			if err := errors.Join(scanErr, herr, oherr, berr, cerr); err != nil {
				return commitrequest.Request{}, err
			}
			if hasHash {
				hr, err := catalog.DecodeTokenHashRecord(hashVal)
				if err != nil {
					return commitrequest.Request{}, err
				}
				if !hasExisting || hr.TokenID != existingID {
					if policy == adminForceRotate {
						return commitrequest.Request{}, errors.New("the new admin token sha256 digest is already used by another token")
					}
					return commitrequest.Request{}, errors.New("the configured --admin-token sha256 digest is already used by another token")
				}
			}
			var (
				mutations []logentry.Mutation
				writes    []commitrequest.Range
				marks     []commitrequest.Mark
				after     = beforeBytes
			)
			if hasExisting && policy == adminBootstrap {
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
					hashBytes, err := catalog.EncodeTokenHashRecord(catalog.TokenHashRecord{TokenID: existingID})
					if err != nil {
						return commitrequest.Request{}, err
					}
					mutations = append(mutations,
						logentry.TableDelete{Key: oldHashKey},
						logentry.TablePut{Key: hashKey, Value: hashBytes},
					)
					writes = append(writes, commitrequest.Point(oldHashKey), commitrequest.Point(hashKey))
				}
			} else {
				if hasExisting {
					oldTokKey := catalog.TokenKey(existingID)
					oldTokBytes, err := catalog.EncodeTokenRecord(existingRec)
					if err != nil {
						return commitrequest.Request{}, err
					}
					after -= int64(len(oldTokBytes))
					mutations = append(mutations, logentry.TableDelete{Key: oldTokKey})
					writes = append(writes, commitrequest.Point(oldTokKey))
					if hasOldHash {
						after -= int64(len(oldHashVal))
						if existingRec.Digest != digest {
							oldHashKey := catalog.TokenHashKey(existingRec.Digest)
							mutations = append(mutations, logentry.TableDelete{Key: oldHashKey})
							writes = append(writes, commitrequest.Point(oldHashKey))
						}
					}
				}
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
			ispan := catalog.IssuerSpan()
			return commitrequest.Request{
				Snapshot: lsn,
				Reads: []commitrequest.Range{
					{Lower: rspan.Start, Upper: rspan.End},
					{Lower: tspan.Start, Upper: tspan.End},
					{Lower: hspan.Start, Upper: hspan.End},
					{Lower: ispan.Start, Upper: ispan.End},
				},
				Writes:             writes,
				Mutations:          mutations,
				Marks:              marks,
				BaseCatalogVersion: ids.CatalogVersion(rawVer),
				CatalogChange:      opt.Some(commitrequest.CatalogChange{}),
				DiskFullPolicy:     commitrequest.DiskFullAllowInternal,
			}, nil
		},
		Committed:    shardcommit.CommittedOnly,
		Unknown:      shardcommit.UnknownErr,
		BeforeCommit: beforeCommit,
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
	if err != nil {
		return 0, err
	}
	return ans.LSN, nil
}

func writeAdminTokenFile(fsys vfs.FS, dir, path, raw string) error {
	if err := makeDataDir(fsys, dir); err != nil {
		return err
	}
	return atomicfile.Write(fsys, dir, path, []byte(raw))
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
	n.tokenUsage.Prune(ver, func(id ids.ObjectID) bool {
		_, ok := snap.TokenByID(id)
		return ok
	})
	if ver == 0 {
		n.catObservers.Seed(snap)
		return
	}
	n.catObservers.Notify(snap, ver, now)
}
