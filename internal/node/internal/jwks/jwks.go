// Package jwks owns per-issuer JWKS public key caches and background fetch
// tasks for one node.
//
// Invariants:
//   - All fields of Manager are unexported so hub packages holding *Manager
//     expose no internal synchronization or map state.
//   - Each live TOKEN ISSUER (keyed by ids.ObjectID) owns one
//     background.Maintenance task. Outbound HTTP GET requests run only inside
//     that task's step, never inline in LookupKeys, and never while holding
//     m.mu.
//   - OnCatalogApplied ignores any ids.CatalogVersion <= m.appliedVer under
//     m.mu. Updating an issuer with an unchanged jwks_url updates only its
//     name and preserves cached keys, fetchedAt, failing, lastAttemptAt,
//     nextRefreshAt, inFlight, and active task. New issuers and jwks_url
//     changes leave nextRefreshAt unset so the first step fetches immediately
//     even if the clock steps backward before it runs. Changing jwks_url bumps
//     urlEpoch, clears cached state, closes any prior inFlight channel, and
//     wakes the task. Dropping an issuer removes it, closes any inFlight
//     channel, tracks the pending close under m.mu, unlocks m.mu, and closes
//     its task. Manager.Close waits for every task close already started by
//     OnCatalogApplied and joins any non-canceled close error.
//   - m.clk.Now() is read under m.mu whenever compared against
//     mutex-protected timestamps.
//   - A step records (id, urlEpoch) before fetching and drops its result if
//     either changed or Manager closed. Termination potential is the count of
//     due reasons (pending inFlight call {0,1} plus periodic time due {0,1});
//     each step executes at most one fetch, consumes the reasons it saw,
//     closes any pending inFlight.done at most once under m.mu, and schedules
//     Next.At strictly after the step's clock reading (clamped to
//     RefreshInterval on backward clock jumps).
//   - HTTP responses are never redirected, must return 2xx, and are capped at
//     MaxBodyBytes+1 bytes read without draining excess bytes or non-2xx
//     bodies. Fetch failures never discard a previously cached KeySet and log
//     transition-only jwks_fetch_failing / jwks_fetch_recovered events without
//     raw HTTP, URL, or JSON error text.
//   - Dialing validates every resolved IP in net.Dialer.Control before
//     connect(2) to block special-use addresses and non-loopback http targets
//     (defeating DNS rebinding), with Proxy disabled and TLS 1.2+ using OS
//     root CAs.
package jwks

import (
	"cmp"
	"context"
	"crypto/x509"
	"errors"
	"fmt"
	"io"
	"maps"
	"net"
	"net/http"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/osmiadb/osmia/internal/background"
	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/gen/defs/events"
	"github.com/osmiadb/osmia/internal/logging"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/auth"
	"github.com/osmiadb/osmia/internal/queryprocessor/auth/jose"
	"github.com/osmiadb/osmia/internal/queryprocessor/authz"
	"github.com/osmiadb/osmia/internal/testkit/testport"
)

const (
	// RefreshInterval is the periodic JWKS refresh interval per issuer.
	RefreshInterval = 10 * time.Minute
	// FetchTimeout is the maximum duration of one JWKS HTTP fetch attempt.
	FetchTimeout = 10 * time.Second
	// FailureCooldown is the minimum interval before a request triggers an
	// on-demand retry after a previous fetch attempt.
	FailureCooldown = 10 * time.Second
	// MaxBodyBytes is the maximum accepted JWKS response body length.
	MaxBodyBytes = jose.MaxJWKSBodyBytes
)

// Config configures a Manager. Executor, Clock, and StopOnFailure are required.
//
//exhaustruct:enforce
type Config struct {
	Executor      *background.Executor
	Clock         clock.Clock
	Logger        *logging.Logger
	StopOnFailure func(error)
}

// Stat holds one node-local issuer row for system.token_issuer_stats.
type Stat struct {
	Name             authz.IssuerName
	NodeID           string
	JwksFetchFailing bool
	JwksFetchedAt    opt.Val[time.Time]
}

type fetchCall struct {
	done chan struct{}
}

type closingBatch struct {
	done chan struct{}
	err  error
}

type testHooks struct {
	beforeApplyLock   func(ver ids.CatalogVersion)
	beforeDropClose   func()
	beforeFetchCommit func(id ids.ObjectID, urlEpoch uint64)
}

type issuerState struct {
	m        *Manager
	id       ids.ObjectID
	name     authz.IssuerName
	url      authz.JWKSURL
	urlEpoch uint64
	task     *background.Task

	keys          opt.Val[jose.KeySet]
	fetchedAt     opt.Val[time.Time]
	failing       bool
	lastAttemptAt opt.Val[time.Time]
	nextRefreshAt opt.Val[time.Time]
	inFlight      *fetchCall
}

// Manager owns per-issuer JWKS caches and background.Maintenance fetch tasks.
type Manager struct {
	ex            *background.Executor
	clk           clock.Clock
	logger        *logging.Logger
	stopOnFailure func(error)
	client        *http.Client

	hooks testHooks

	mu         sync.Mutex
	closed     bool
	appliedVer ids.CatalogVersion
	byID       map[ids.ObjectID]*issuerState
	closing    map[*closingBatch]struct{}
}

var (
	_ authz.CatalogObserver = (*Manager)(nil)
	_ auth.IssuerKeySource  = (*Manager)(nil)
)

// New returns a Manager using OS root CAs and dial-time SSRF protection.
func New(cfg Config) *Manager {
	return newManager(cfg, nil, nil)
}

func newManager(cfg Config, rootCAs *x509.CertPool, resolver *net.Resolver) *Manager {
	if cfg.Executor == nil || cfg.Clock == nil || cfg.StopOnFailure == nil {
		// Precondition: callers supply non-nil Executor, Clock, and StopOnFailure.
		panic("jwks.New requires non-nil Executor, Clock, and StopOnFailure")
	}
	return &Manager{
		ex:            cfg.Executor,
		clk:           cfg.Clock,
		logger:        cfg.Logger,
		stopOnFailure: cfg.StopOnFailure,
		client:        newHTTPClient(rootCAs, resolver),
		byID:          map[ids.ObjectID]*issuerState{},
		closing:       map[*closingBatch]struct{}{},
	}
}

// OnCatalogApplied reconciles per-issuer tasks with snap when ver is strictly
// greater than the highest catalog version already applied.
func (m *Manager) OnCatalogApplied(snap authz.Snapshot, ver ids.CatalogVersion, _ time.Time) {
	if snap == nil {
		return
	}
	if m.hooks.beforeApplyLock != nil {
		m.hooks.beforeApplyLock(ver)
	}
	issuers := snap.Issuers()
	live := make(map[ids.ObjectID]authz.IssuerEntry, len(issuers))
	for _, entry := range issuers {
		live[entry.ID] = entry
	}

	var (
		toWake  []*background.Task
		toClose []*background.Task
	)
	m.mu.Lock()
	if m.closed || ver <= m.appliedVer {
		m.mu.Unlock()
		return
	}
	m.appliedVer = ver

	for _, id := range slices.Sorted(maps.Keys(m.byID)) {
		if _, ok := live[id]; ok {
			continue
		}
		s := m.byID[id]
		delete(m.byID, id)
		closeInFlightLocked(s)
		if s.task != nil {
			toClose = append(toClose, s.task)
			s.task = nil
		}
	}

	for _, id := range slices.Sorted(maps.Keys(live)) {
		entry := live[id]
		s, exists := m.byID[id]
		if !exists {
			s = &issuerState{
				m:             m,
				id:            id,
				name:          entry.Name,
				url:           entry.JWKSURL,
				urlEpoch:      1,
				nextRefreshAt: opt.None[time.Time](),
			}
			task := m.ex.Register(
				fmt.Sprintf("jwks-issuer-%d", uint64(id)),
				background.Maintenance,
				s.step,
				m.stopOnFailure,
			)
			s.task = task
			m.byID[id] = s
			toWake = append(toWake, task)
			continue
		}
		s.name = entry.Name
		if s.url == entry.JWKSURL {
			continue
		}
		s.urlEpoch++
		s.url = entry.JWKSURL
		s.keys = opt.None[jose.KeySet]()
		s.fetchedAt = opt.None[time.Time]()
		s.failing = false
		s.lastAttemptAt = opt.None[time.Time]()
		s.nextRefreshAt = opt.None[time.Time]()
		closeInFlightLocked(s)
		if s.task != nil {
			toWake = append(toWake, s.task)
		}
	}
	var batch *closingBatch
	if len(toClose) > 0 {
		batch = &closingBatch{done: make(chan struct{})}
		m.closing[batch] = struct{}{}
	}
	m.mu.Unlock()

	for _, t := range toWake {
		t.Wake()
	}
	if len(toClose) > 0 {
		if m.hooks.beforeDropClose != nil {
			m.hooks.beforeDropClose()
		}
		var closeErr error
		for _, t := range toClose {
			if cerr := t.Close(); cerr != nil && !errors.Is(cerr, context.Canceled) {
				closeErr = errors.Join(closeErr, fmt.Errorf("close jwks task: %w", cerr))
			}
		}
		m.mu.Lock()
		batch.err = closeErr
		delete(m.closing, batch)
		notifyStop := !m.closed && closeErr != nil
		close(batch.done)
		m.mu.Unlock()
		if notifyStop {
			m.stopOnFailure(closeErr)
		}
	}
}

// LookupKeys returns cached signing keys for issuer without executing HTTP
// inline. It fast-fails during FailureCooldown when no keys are cached and
// no fetch is in flight, and coalesces concurrent callers onto one shared
// background fetch while respecting ctx cancellation per caller.
func (m *Manager) LookupKeys(ctx context.Context, issuer authz.IssuerEntry, wantKid opt.Val[string]) auth.KeyLookupResult {
	m.mu.Lock()
	if m.closed {
		m.mu.Unlock()
		return auth.KeysUnavailable()
	}
	s, ok := m.byID[issuer.ID]
	if !ok || s.url != issuer.JWKSURL {
		m.mu.Unlock()
		return auth.KeysUnavailable()
	}
	ks, hasKeys := s.keys.Get()
	var missedKid opt.Val[string]
	if hasKeys {
		kid, hasKid := wantKid.Get()
		if !hasKid || ks.HasKeyID(kid) {
			failing := s.failing
			m.mu.Unlock()
			return keysReady(ks, failing)
		}
		missedKid = opt.Some(kid)
	}
	if s.inFlight == nil {
		if last, hasLast := s.lastAttemptAt.Get(); hasLast && inCooldown(m.clk.Now(), last) {
			failing := s.failing
			m.mu.Unlock()
			if hasKeys {
				return keysReady(ks, failing)
			}
			return auth.KeysUnavailable()
		}
		s.inFlight = &fetchCall{done: make(chan struct{})}
	}
	call := s.inFlight
	epoch := s.urlEpoch
	task := s.task
	m.mu.Unlock()

	task.Wake()

	select {
	case <-call.done:
	case <-ctx.Done():
		m.mu.Lock()
		cur, live := m.byID[issuer.ID]
		if !m.closed && live && cur == s && s.urlEpoch == epoch {
			if ready, ok := s.keys.Get(); ok {
				failing := s.failing
				m.mu.Unlock()
				return keysReady(ready, failing)
			}
		}
		m.mu.Unlock()
		return auth.KeysUnavailable()
	}

	m.mu.Lock()
	cur, live := m.byID[issuer.ID]
	if m.closed || !live || cur != s || s.urlEpoch != epoch {
		m.mu.Unlock()
		return auth.KeysUnavailable()
	}
	ready, ok := s.keys.Get()
	failing := s.failing
	m.mu.Unlock()
	if !ok {
		return auth.KeysUnavailable()
	}
	if kid, missed := missedKid.Get(); missed && ready.HasKeyID(kid) {
		testport.Scene(testport.JWTKeyRotatedOnUnknownKid)
	}
	return keysReady(ready, failing)
}

func keysReady(ks jose.KeySet, failing bool) auth.KeyLookupResult {
	if failing {
		testport.Scene(testport.JWTVerifiedUnderJWKSFailure)
	}
	return auth.KeysReady(ks)
}

// Stats returns node-local JWKS fetch status rows sorted by (name, node_id).
func (m *Manager) Stats(nodeID string) []Stat {
	m.mu.Lock()
	out := make([]Stat, 0, len(m.byID))
	for _, s := range m.byID {
		out = append(out, Stat{
			Name:             s.name,
			NodeID:           nodeID,
			JwksFetchFailing: s.failing,
			JwksFetchedAt:    s.fetchedAt,
		})
	}
	m.mu.Unlock()
	slices.SortFunc(out, func(a, b Stat) int {
		if c := cmp.Compare(a.Name.String(), b.Name.String()); c != 0 {
			return c
		}
		return cmp.Compare(a.NodeID, b.NodeID)
	})
	return out
}

// Close marks m closed, releases all waiting callers, stops every per-issuer
// background task, and closes idle HTTP connections.
func (m *Manager) Close() error {
	m.mu.Lock()
	if m.closed {
		m.mu.Unlock()
		return nil
	}
	m.closed = true
	idsSorted := slices.Sorted(maps.Keys(m.byID))
	toClose := make([]*background.Task, 0, len(idsSorted))
	for _, id := range idsSorted {
		s := m.byID[id]
		delete(m.byID, id)
		closeInFlightLocked(s)
		if s.task != nil {
			toClose = append(toClose, s.task)
			s.task = nil
		}
	}
	pending := slices.Collect(maps.Keys(m.closing))
	m.mu.Unlock()

	var err error
	for _, t := range toClose {
		if cerr := t.Close(); cerr != nil && !errors.Is(cerr, context.Canceled) {
			err = errors.Join(err, fmt.Errorf("close jwks task: %w", cerr))
		}
	}
	for _, b := range pending {
		<-b.done
		err = errors.Join(err, b.err)
	}
	m.client.CloseIdleConnections()
	return err
}

func (s *issuerState) step(stepCtx context.Context) (background.Next, error) {
	m := s.m

	m.mu.Lock()
	cur, live := m.byID[s.id]
	if m.closed || !live || cur != s {
		m.mu.Unlock()
		return background.Next{}, nil
	}
	pendingDue := s.inFlight != nil
	periodicDue := false
	var nextAt time.Time
	if due, ok := s.nextRefreshAt.Get(); ok {
		now := m.clk.Now()
		if !now.Before(due) {
			periodicDue = true
		} else {
			if maxDue := now.Add(RefreshInterval); due.After(maxDue) {
				due = maxDue
				s.nextRefreshAt = opt.Some(due)
			}
			nextAt = due
		}
	} else {
		periodicDue = true
	}
	if !pendingDue && !periodicDue {
		m.mu.Unlock()
		return background.Next{At: nextAt}, nil
	}
	epoch := s.urlEpoch
	rawURL := s.url.String()
	m.mu.Unlock()

	keySet, fetchErr := m.doFetch(stepCtx, rawURL)
	if stepCtx.Err() != nil {
		m.mu.Lock()
		cur, live = m.byID[s.id]
		if !m.closed && live && cur == s && s.urlEpoch == epoch {
			closeInFlightLocked(s)
		}
		m.mu.Unlock()
		return background.Next{}, nil
	}
	if m.hooks.beforeFetchCommit != nil {
		m.hooks.beforeFetchCommit(s.id, epoch)
	}

	m.mu.Lock()
	cur, live = m.byID[s.id]
	if m.closed || !live || cur != s || s.urlEpoch != epoch {
		m.mu.Unlock()
		return background.Next{}, nil
	}
	finishNow := m.clk.Now()
	s.lastAttemptAt = opt.Some(finishNow)
	nextAt = finishNow.Add(RefreshInterval)
	s.nextRefreshAt = opt.Some(nextAt)

	var logFail, logRecover bool
	issuerName := s.name
	if fetchErr != nil {
		if testport.Enabled && testport.Defect(testport.JWKSClearsCacheOnFailure) {
			s.keys = opt.None[jose.KeySet]()
		}
		if !s.failing {
			s.failing = true
			logFail = true
		}
	} else {
		s.keys = opt.Some(keySet)
		s.fetchedAt = opt.Some(finishNow)
		if s.failing {
			s.failing = false
			logRecover = true
		}
	}
	closeInFlightLocked(s)
	m.mu.Unlock()

	if m.logger != nil {
		name := dberr.Sprintf("%s", dberr.IdentOf(issuerName))
		if logFail {
			m.logger.Log(context.Background(), events.JwksFetchFailing(name))
		} else if logRecover {
			m.logger.Log(context.Background(), events.JwksFetchRecovered(name))
		}
	}
	return background.Next{At: nextAt}, nil
}

func (m *Manager) doFetch(stepCtx context.Context, rawURL string) (jose.KeySet, error) {
	if stepCtx.Err() != nil {
		return jose.KeySet{}, stepCtx.Err()
	}
	parsed, err := authz.ParseJWKSURL(rawURL)
	if err != nil {
		return jose.KeySet{}, errors.New("jwks url is invalid")
	}
	scheme, err := parseURLScheme(parsed.String())
	if err != nil {
		return jose.KeySet{}, err
	}
	reqCtx, cancel := context.WithCancel(stepCtx)
	defer cancel()

	timer := clock.NewTimer(m.clk, FetchTimeout)
	defer timer.Stop()

	attemptDone := make(chan struct{})
	var (
		keySet   jose.KeySet
		fetchErr error
		timedOut atomic.Bool
	)
	background.ForkJoin(2, func(i int) {
		if i == 0 {
			defer close(attemptDone)
			keySet, fetchErr = m.fetchOnce(reqCtx, parsed.String(), scheme)
			return
		}
		select {
		case <-attemptDone:
		case <-stepCtx.Done():
			cancel()
		case <-timer.C():
			timedOut.Store(true)
			cancel()
		}
	})
	if stepCtx.Err() != nil {
		return jose.KeySet{}, stepCtx.Err()
	}
	if timedOut.Load() {
		return jose.KeySet{}, errors.New("jwks fetch timed out")
	}
	return keySet, fetchErr
}

func (m *Manager) fetchOnce(ctx context.Context, rawURL string, scheme urlScheme) (keySet jose.KeySet, retErr error) {
	req, err := http.NewRequestWithContext(withURLScheme(ctx, scheme), http.MethodGet, rawURL, nil)
	if err != nil {
		return jose.KeySet{}, errors.New("build jwks request failed")
	}
	req.Header.Set("Accept", "application/json")
	resp, err := m.client.Do(req)
	if err != nil {
		return jose.KeySet{}, errors.New("jwks request failed")
	}
	defer func() {
		if cerr := resp.Body.Close(); cerr != nil {
			retErr = errors.Join(retErr, errors.New("close jwks response body failed"))
		}
	}()
	if resp.StatusCode < http.StatusOK || resp.StatusCode >= http.StatusMultipleChoices {
		return jose.KeySet{}, errors.New("jwks endpoint returned non-2xx status")
	}
	body, err := io.ReadAll(io.LimitReader(resp.Body, MaxBodyBytes+1))
	if err != nil {
		return jose.KeySet{}, errors.New("read jwks response body failed")
	}
	if len(body) > MaxBodyBytes {
		return jose.KeySet{}, errors.New("jwks response body exceeds limit")
	}
	ks, err := jose.DecodeJWKS(body)
	if err != nil {
		return jose.KeySet{}, errors.New("decode jwks response failed")
	}
	return ks, nil
}

func closeInFlightLocked(s *issuerState) {
	if s.inFlight != nil {
		call := s.inFlight
		s.inFlight = nil
		close(call.done)
	}
}

func inCooldown(now, last time.Time) bool {
	return !now.Before(last) && now.Before(last.Add(FailureCooldown))
}
