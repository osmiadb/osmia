package check

import (
	"bytes"
	"cmp"
	"maps"
	"slices"
	"strings"
	"time"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/format/shardmap"
	"github.com/osmiadb/osmia/internal/gen/defs/keys"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/authz"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/test/harness/check/checkcore"
	"github.com/osmiadb/osmia/test/harness/history"
)

type tokenSnapshot struct {
	lsn    logentry.LSN
	at     time.Time
	tokens []authz.TokenEntry
}

// buildAuthObs reconstructs non-secret per-operation AuthObservation entries
// from committed Meta token mutations so authcheck verifies AU-1 against real
// token incarnation, expiration, and catalog version state instead of blindly
// suppressing TX-6.
func buildAuthObs(hi *checkcore.HistoryIndex, idem *checkcore.IdempotencyIndex, commits []history.Commit) map[int]checkcore.AuthObservation {
	if hi == nil || len(hi.Ops) == 0 || len(commits) == 0 {
		return nil
	}
	live := map[ids.ObjectID]authz.TokenEntry{}
	var snaps []tokenSnapshot
	for _, cm := range commits {
		if hi.MultiShard && hi.ShardOf[cm.LSN] != shardmap.MetaID {
			continue
		}
		e, err := logentry.DecodeEntry(cm.LSN, cm.Data)
		if err != nil {
			continue
		}
		changed := false
		for _, m := range e.Mutations {
			switch mut := m.(type) {
			case logentry.TablePut:
				if !bytes.HasPrefix(mut.Key, keys.Token.Tag()) {
					continue
				}
				id, kerr := catalog.DecodeTokenKey(mut.Key)
				if kerr != nil {
					continue
				}
				rec, rerr := catalog.DecodeTokenRecord(mut.Value)
				if rerr != nil {
					continue
				}
				live[id] = authz.TokenEntry{
					ID:         id,
					Name:       rec.Name,
					Role:       rec.Role,
					Digest:     rec.Digest,
					Generation: rec.Generation,
					CreatedAt:  rec.CreatedAt,
					ExpiresAt:  rec.ExpiresAt,
				}
				changed = true
			case logentry.TableDelete:
				if !bytes.HasPrefix(mut.Key, keys.Token.Tag()) {
					continue
				}
				id, kerr := catalog.DecodeTokenKey(mut.Key)
				if kerr != nil {
					continue
				}
				if _, existed := live[id]; existed {
					delete(live, id)
					changed = true
				}
			}
		}
		if !changed {
			continue
		}
		tokens := make([]authz.TokenEntry, 0, len(live))
		for _, id := range slices.Sorted(maps.Keys(live)) {
			tokens = append(tokens, live[id])
		}
		slices.SortFunc(tokens, func(a, b authz.TokenEntry) int {
			return cmp.Compare(a.Name.String(), b.Name.String())
		})
		snaps = append(snaps, tokenSnapshot{
			lsn:    cm.LSN,
			at:     e.LeaderTime,
			tokens: tokens,
		})
	}
	if len(snaps) == 0 {
		return nil
	}
	out := map[int]checkcore.AuthObservation{}
	for i, op := range hi.Ops {
		if op.Request == nil {
			continue
		}
		tokName, hasTok := op.Request.TokenName.Get()
		if !hasTok {
			continue
		}
		upper := hi.Upper(idem, i)
		snapIdx := -1
		for k, sn := range snaps {
			if sn.lsn <= upper {
				snapIdx = k
			} else {
				break
			}
		}
		if snapIdx < 0 {
			continue
		}
		sn := snaps[snapIdx]
		obsAt := sn.at
		if lt, ok := hi.LeaderTime[upper]; ok && !lt.IsZero() {
			obsAt = lt
		}
		idx, isLive := slices.BinarySearchFunc(sn.tokens, tokName, func(e authz.TokenEntry, name string) int {
			return strings.Compare(e.Name.String(), name)
		})
		cred := checkcore.CredentialIncarnation{
			RoleNames: slices.Clone(op.Request.RoleNames),
		}
		if isLive {
			entry := sn.tokens[idx]
			cred.TokenID = opt.Some(entry.ID)
			cred.Generation = opt.Some(entry.Generation)
			cred.ExpiresAt = entry.ExpiresAt
			cred.RoleNames = []string{entry.Role.String()}
		}
		out[i] = checkcore.AuthObservation{
			Credential:     cred,
			CatalogVersion: sn.lsn,
			ObservedAt:     obsAt,
			TokenLive:      isLive,
		}
	}
	if len(out) == 0 {
		return nil
	}
	return out
}
