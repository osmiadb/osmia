// Package tlsreload owns the server TLS certificate pair, its TLS 1.2+ AEAD
// tls.Config builder, its 1-minute reload loop, transition-only reload
// logging, and expiry reporting.
//
// # Invariants
//
//   - All fields of Reloader are unexported so hub packages holding *Reloader
//     expose no internal state, map, or synchronization primitive.
//   - Files are read exclusively through vfs.FS with an internal maxPEMBytes
//     cap. Error messages and logs never contain certificate or key bytes.
//   - Unchanged cert and key bytes are neither re-parsed nor swapped; if a
//     previous reload had failed and disk bytes match the active pair again,
//     failing clears and tls_reload_recovered is logged once.
//   - On any read or parse failure (including mismatched cert/key pairs), the
//     previous valid certificate pair remains active.
//   - tls_reload_failing and tls_reload_recovered are emitted strictly on
//     healthy/failing state transitions.
package tlsreload

import (
	"bytes"
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"sync"
	"sync/atomic"
	"time"

	"github.com/osmiadb/osmia/internal/background"
	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/gen/defs/events"
	"github.com/osmiadb/osmia/internal/logging"
	"github.com/osmiadb/osmia/internal/metrics"
)

// ReloadInterval is the fixed interval between TLS certificate reload checks.
const ReloadInterval = time.Minute

const (
	certLabel   = "server"
	taskName    = "tls reload"
	maxPEMBytes = 4 << 20
)

type pemKind uint8

const (
	pemCert pemKind = iota
	pemKey
)

func (k pemKind) label() string {
	switch k {
	case pemCert:
		return "certificate"
	case pemKey:
		return "key"
	}
	panic(fmt.Sprintf("unknown pemKind %d", k))
}

func (k pemKind) sizeLimitMsg() dberr.ConstMsg {
	switch k {
	case pemCert:
		return "the TLS certificate file exceeds the size limit"
	case pemKey:
		return "the TLS key file exceeds the size limit"
	}
	panic(fmt.Sprintf("unknown pemKind %d", k))
}

func (k pemKind) readErrMsg(err error) dberr.ConstMsg {
	switch k {
	case pemCert:
		switch {
		case errors.Is(err, fs.ErrNotExist):
			return "the TLS certificate file does not exist"
		case errors.Is(err, fs.ErrPermission):
			return "permission denied reading the TLS certificate file"
		default:
			return "cannot read the TLS certificate file"
		}
	case pemKey:
		switch {
		case errors.Is(err, fs.ErrNotExist):
			return "the TLS key file does not exist"
		case errors.Is(err, fs.ErrPermission):
			return "permission denied reading the TLS key file"
		default:
			return "cannot read the TLS key file"
		}
	}
	panic(fmt.Sprintf("unknown pemKind %d", k))
}

type loadedCert struct {
	tlsCert  *tls.Certificate
	certPEM  []byte
	keyPEM   []byte
	notAfter time.Time
}

// Reloader holds the active TLS certificate pair and reloads it from vfs.FS
// every ReloadInterval.
type Reloader struct {
	fs       vfs.FS
	certPath string
	keyPath  string
	logger   *logging.Logger
	cert     atomic.Pointer[loadedCert]

	mu      sync.Mutex
	failing bool
	task    *background.Task
}

// Open reads and validates the initial certPath and keyPath pair from fsys and
// returns a Reloader serving that pair.
func Open(fsys vfs.FS, certPath, keyPath string, logger *logging.Logger) (*Reloader, error) {
	if fsys == nil {
		return nil, errors.New("TLS reloader requires a filesystem")
	}
	if certPath == "" || keyPath == "" {
		return nil, errors.New("TLS certificate and key paths must both be set")
	}
	certPEM, msg, err := readPEM(fsys, certPath, pemCert)
	if err != nil {
		return nil, fmt.Errorf("load TLS certificate %s: %s: %w", certPath, msg, err)
	}
	keyPEM, msg, err := readPEM(fsys, keyPath, pemKey)
	if err != nil {
		return nil, fmt.Errorf("load TLS key %s: %s: %w", keyPath, msg, err)
	}
	lc, msg, err := parsePair(certPEM, keyPEM)
	if err != nil {
		return nil, fmt.Errorf("load TLS key pair (%s, %s): %s: %w", certPath, keyPath, msg, err)
	}
	r := &Reloader{
		fs:       fsys,
		certPath: certPath,
		keyPath:  keyPath,
		logger:   logger,
	}
	r.cert.Store(lc)
	return r, nil
}

// Start registers the periodic ReloadInterval maintenance task on ex and
// schedules its first run at clk.Now().Add(ReloadInterval).
func (r *Reloader) Start(ex *background.Executor, clk clock.Clock, stopOnFailure func(error)) {
	r.mu.Lock()
	task := ex.Register(taskName, background.Maintenance, func(ctx context.Context) (background.Next, error) {
		r.Reload(ctx)
		return background.Next{After: ReloadInterval}, nil
	}, stopOnFailure)
	r.task = task
	r.mu.Unlock()
	task.Schedule(clk.Now().Add(ReloadInterval))
}

// Close stops the periodic reload task if it was started.
func (r *Reloader) Close() error {
	r.mu.Lock()
	task := r.task
	r.task = nil
	r.mu.Unlock()
	if task == nil {
		return nil
	}
	return task.Close()
}

// Reload checks certPath and keyPath, swaps in a valid changed pair, keeps the
// previous pair on any error, and emits tls_reload_failing or
// tls_reload_recovered only on state transitions. It reports whether the files
// on disk are currently valid.
func (r *Reloader) Reload(ctx context.Context) bool {
	r.mu.Lock()
	defer r.mu.Unlock()

	certPEM, msg, err := readPEM(r.fs, r.certPath, pemCert)
	if err != nil {
		r.markFailingLocked(ctx, msg)
		return false
	}
	keyPEM, msg, err := readPEM(r.fs, r.keyPath, pemKey)
	if err != nil {
		r.markFailingLocked(ctx, msg)
		return false
	}
	prev := r.cert.Load()
	if prev != nil && bytes.Equal(certPEM, prev.certPEM) && bytes.Equal(keyPEM, prev.keyPEM) {
		r.markRecoveredLocked(ctx)
		return true
	}
	lc, msg, err := parsePair(certPEM, keyPEM)
	if err != nil {
		r.markFailingLocked(ctx, msg)
		return false
	}
	r.cert.Store(lc)
	r.markRecoveredLocked(ctx)
	return true
}

// TLSConfig builds a fresh *tls.Config allowing TLS 1.2+ with ECDHE AEAD
// cipher suites only and ALPN h2 + http/1.1, serving certificates dynamically
// from r.
func (r *Reloader) TLSConfig() *tls.Config {
	return &tls.Config{
		MinVersion: tls.VersionTLS12,
		CipherSuites: []uint16{
			tls.TLS_ECDHE_ECDSA_WITH_AES_128_GCM_SHA256,
			tls.TLS_ECDHE_RSA_WITH_AES_128_GCM_SHA256,
			tls.TLS_ECDHE_ECDSA_WITH_AES_256_GCM_SHA384,
			tls.TLS_ECDHE_RSA_WITH_AES_256_GCM_SHA384,
			tls.TLS_ECDHE_ECDSA_WITH_CHACHA20_POLY1305_SHA256,
			tls.TLS_ECDHE_RSA_WITH_CHACHA20_POLY1305_SHA256,
		},
		NextProtos: []string{"h2", "http/1.1"},
		GetCertificate: func(*tls.ClientHelloInfo) (*tls.Certificate, error) {
			lc := r.cert.Load()
			if lc == nil {
				return nil, errors.New("no TLS certificate is loaded")
			}
			return lc.tlsCert, nil
		},
	}
}

// CertExpiry reports the expiry timestamp of the active server certificate.
func (r *Reloader) CertExpiry() []metrics.TLSCertExpiry {
	lc := r.cert.Load()
	if lc == nil {
		return nil
	}
	return []metrics.TLSCertExpiry{{Certificate: certLabel, NotAfter: lc.notAfter}}
}

func (r *Reloader) markFailingLocked(ctx context.Context, reason dberr.ConstMsg) {
	if r.failing {
		return
	}
	r.failing = true
	if r.logger != nil {
		r.logger.Log(ctx, events.TlsReloadFailing(dberr.Sprintf(certLabel), dberr.Const(reason)))
	}
}

func (r *Reloader) markRecoveredLocked(ctx context.Context) {
	if !r.failing {
		return
	}
	r.failing = false
	if r.logger != nil {
		r.logger.Log(ctx, events.TlsReloadRecovered(dberr.Sprintf(certLabel)))
	}
}

func readPEM(fsys vfs.FS, path string, kind pemKind) ([]byte, dberr.ConstMsg, error) {
	f, err := fsys.Open(path)
	if err != nil {
		return nil, kind.readErrMsg(err), err
	}
	data, rerr := io.ReadAll(io.LimitReader(f, maxPEMBytes+1))
	cerr := f.Close()
	if rerr != nil {
		return nil, kind.readErrMsg(rerr), errors.Join(rerr, cerr)
	}
	if cerr != nil {
		return nil, kind.readErrMsg(cerr), cerr
	}
	if len(data) > maxPEMBytes {
		return nil, kind.sizeLimitMsg(), fmt.Errorf("TLS %s file exceeds %d bytes", kind.label(), maxPEMBytes)
	}
	return data, "", nil
}

func parsePair(certPEM, keyPEM []byte) (*loadedCert, dberr.ConstMsg, error) {
	pair, err := tls.X509KeyPair(certPEM, keyPEM)
	if err != nil {
		return nil, "the TLS certificate and key do not form a valid pair", errors.New("TLS certificate and key do not form a valid pair")
	}
	if len(pair.Certificate) == 0 {
		return nil, "the TLS certificate chain is empty", errors.New("TLS certificate chain is empty")
	}
	leaf := pair.Leaf
	if leaf == nil {
		leaf, err = x509.ParseCertificate(pair.Certificate[0])
		if err != nil {
			return nil, "the TLS leaf certificate cannot be parsed", errors.New("TLS leaf certificate cannot be parsed")
		}
		pair.Leaf = leaf
	}
	return &loadedCert{
		tlsCert:  &pair,
		certPEM:  bytes.Clone(certPEM),
		keyPEM:   bytes.Clone(keyPEM),
		notAfter: leaf.NotAfter,
	}, "", nil
}
