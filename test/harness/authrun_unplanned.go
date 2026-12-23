package harness

import (
	"context"
	"fmt"
	"sync"
	"sync/atomic"

	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/test/harness/history"
	"github.com/osmiadb/osmia/test/harness/workload"
)

type dynTokenState struct {
	mu    sync.Mutex
	cur   []authIdentity
	stale []opt.Val[authIdentity]
}

func (s *dynTokenState) get(slot int, wantStale bool) authIdentity {
	s.mu.Lock()
	defer s.mu.Unlock()
	if wantStale {
		if prev, ok := s.stale[slot].Get(); ok {
			return prev
		}
	}
	return s.cur[slot]
}

func (s *dynTokenState) replace(slot int, next authIdentity) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.stale[slot] = opt.Some(s.cur[slot])
	s.cur[slot] = next
}

type authUnplannedEnv struct {
	ctx          context.Context
	seed         Seed
	plan         workload.AuthLoadPlan
	dynRoles     []string
	dynTokens    *dynTokenState
	ids          map[string]authIdentity
	admW         *serverClient
	newClient    func(authIdentity) (*serverClient, error)
	rec          *recorder
	killedMidRun *atomic.Bool
}

func (e *authUnplannedEnv) resolveCaller(c workload.AuthCaller) authIdentity {
	return workload.MatchAuthCaller(c, workload.AuthCallerCases[authIdentity]{
		DynCurrent: func(v workload.AuthCallerDynCurrent) authIdentity {
			return e.dynTokens.get(v.TokenSlot, false)
		},
		DynStale: func(v workload.AuthCallerDynStale) authIdentity {
			return e.dynTokens.get(v.TokenSlot, true)
		},
		ReadAll: func(workload.AuthCallerReadAll) authIdentity {
			return e.ids[workload.AuthTokReadAll]
		},
		Monitor: func(workload.AuthCallerMonitor) authIdentity {
			return e.ids[workload.AuthTokMonitor]
		},
	})
}

func (e *authUnplannedEnv) sendOp(id authIdentity, workerID int, op workload.TxOp) error {
	cl, cerr := e.newClient(id)
	if cerr != nil {
		if e.killedMidRun.Load() {
			return nil
		}
		return cerr
	}
	defer cl.close()
	if _, _, _, serr := cl.sendOp(e.ctx, 0, workerID, op, "", e.rec); serr != nil {
		if e.killedMidRun.Load() {
			return nil
		}
		return serr
	}
	return nil
}

func (e *authUnplannedEnv) runOp(w int, op workload.AuthUnplannedOp) error {
	markerOffset := uint64(op.Marker - workload.AuthUnplannedMarkerBase)
	return op.Match(workload.AuthUnplannedActionCases[func() error]{
		Grant: func(a workload.AuthGrantAction) func() error {
			return func() error {
				if _, _, _, err := e.admW.sendOp(e.ctx, 0, 50+w, workload.AuthGrantDDLOp(op.Marker, a), "", e.rec); err != nil && !e.killedMidRun.Load() {
					return err
				}
				return nil
			}
		},
		Revoke: func(a workload.AuthRevokeAction) func() error {
			return func() error {
				if _, _, _, err := e.admW.sendOp(e.ctx, 0, 50+w, workload.AuthRevokeDDLOp(op.Marker, a), "", e.rec); err != nil && !e.killedMidRun.Load() {
					return err
				}
				return nil
			}
		},
		AlterToken: func(a workload.AuthAlterTokenAction) func() error {
			return func() error {
				cur := e.dynTokens.get(a.Slot, false)
				tokName, _ := cur.tokenName.Get()
				curGen, _ := cur.tokenGen.Get()
				newTok, newSHA, derr := deriveNamedToken(uint64(e.seed), workload.StreamAuth+2000+markerOffset)
				if derr != nil {
					return derr
				}
				ddl := workload.AuthDDLOp(op.Marker, fmt.Sprintf("ALTER TOKEN %s SET (sha256 = '%s')", tokName, newSHA))
				out, _, _, err := e.admW.sendOp(e.ctx, 0, 50+w, ddl, "", e.rec)
				if err != nil {
					if e.killedMidRun.Load() {
						return nil
					}
					return err
				}
				if out == history.OK {
					e.dynTokens.replace(a.Slot, authIdentity{
						token:     opt.Some(newTok),
						tokenName: opt.Some(tokName),
						tokenGen:  opt.Some(curGen + 1),
						roleNames: []string{e.dynRoles[a.Slot]},
					})
				}
				return nil
			}
		},
		DropCreateToken: func(a workload.AuthDropCreateTokenAction) func() error {
			return func() error {
				cur := e.dynTokens.get(a.Slot, false)
				oldName, _ := cur.tokenName.Get()
				freshName := fmt.Sprintf("t_dyn_%d_%d", a.Slot, op.Seq+1)
				newTok, newSHA, derr := deriveNamedToken(uint64(e.seed), workload.StreamAuth+3000+markerOffset)
				if derr != nil {
					return derr
				}
				ddl := workload.AuthDDLOp(op.Marker,
					"DROP TOKEN "+oldName,
					fmt.Sprintf("CREATE TOKEN %s WITH (role = '%s', sha256 = '%s')", freshName, e.dynRoles[a.Slot], newSHA),
				)
				out, _, _, err := e.admW.sendOp(e.ctx, 0, 50+w, ddl, "", e.rec)
				if err != nil {
					if e.killedMidRun.Load() {
						return nil
					}
					return err
				}
				if out == history.OK {
					e.dynTokens.replace(a.Slot, authIdentity{
						token:     opt.Some(newTok),
						tokenName: opt.Some(freshName),
						tokenGen:  opt.Some(history.TokenGeneration(1)),
						roleNames: []string{e.dynRoles[a.Slot]},
					})
				}
				return nil
			}
		},
		Read: func(a workload.AuthReadAction) func() error {
			return func() error {
				return e.sendOp(e.resolveCaller(a.Caller), 40+w, workload.AuthUnplannedReadOp(a.Shape))
			}
		},
		Write: func(a workload.AuthWriteAction) func() error {
			return func() error {
				return e.sendOp(e.resolveCaller(a.Caller), 40+w, workload.AuthUnplannedWriteOp(op.Marker, a))
			}
		},
		Replay: func(a workload.AuthReplayAction) func() error {
			return func() error {
				srcOp := e.plan.Unplanned[a.ReplayOf]
				srcWrite, ok := srcOp.Action.(workload.AuthWriteAction)
				if !ok {
					return fmt.Errorf("replay target index %d holds %T, want AuthWriteAction", a.ReplayOf, srcOp.Action)
				}
				return e.sendOp(e.resolveCaller(a.Caller), 40+w, workload.AuthUnplannedWriteOp(srcOp.Marker, srcWrite))
			}
		},
		StreamOpenClose: func(a workload.AuthStreamOpenCloseAction) func() error {
			return func() error {
				id := e.resolveCaller(a.Caller)
				cl, cerr := e.newClient(id)
				if cerr != nil {
					if e.killedMidRun.Load() {
						return nil
					}
					return cerr
				}
				defer cl.close()
				tn := fmt.Sprintf("auth-dyn-%d-%d", w, op.Seq)
				connN := op.Seq + 1
				invoked := e.rec.eventCount()
				sub, subRes, serr := openSubscribedConsume(e.ctx, cl, workload.AuthConsumer, tn)
				if serr == nil {
					e.rec.consume(id.applyConsume(history.ConsumeRecord{
						Worker:    40 + w,
						Life:      0,
						Kind:      history.ConsumeSubscribed,
						Consumer:  workload.AuthConsumer,
						Conn:      connN,
						OneTenant: tn,
						Subscribed: &history.SubscribeRecord{
							SubscribedTarget:     subRes.GetTarget(),
							SubscribedMaxDeliver: subRes.GetMaxDeliver(),
							Invoked:              invoked,
						},
					}))
					_ = sub.stream.Close()
					e.rec.consume(id.applyConsume(history.ConsumeRecord{
						Worker:    40 + w,
						Life:      0,
						Kind:      history.ConsumeDisconnect,
						Consumer:  workload.AuthConsumer,
						Conn:      connN,
						OneTenant: tn,
					}))
					return nil
				}
				o, code, reason, oerr := outcomeOf(serr)
				if oerr != nil {
					return oerr
				}
				if o == history.Unknown && e.killedMidRun.Load() {
					return nil
				}
				e.rec.consume(id.applyConsume(history.ConsumeRecord{
					Worker:    40 + w,
					Life:      0,
					Kind:      history.ConsumeSubscribeFailed,
					Consumer:  workload.AuthConsumer,
					Conn:      connN,
					OneTenant: tn,
					SubscribeFailure: &history.SubscribeFailureRecord{
						Invoked: invoked,
						Code:    code,
						Reason:  reason,
						Error:   serr.Error(),
					},
				}))
				return nil
			}
		},
	})()
}
