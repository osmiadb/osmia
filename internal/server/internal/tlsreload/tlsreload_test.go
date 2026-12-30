package tlsreload

import (
	"bytes"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"log/slog"
	"math/big"
	"net"
	"strings"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/osmiadb/osmia/internal/background"
	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/logging"
	"github.com/osmiadb/osmia/internal/testkit/backgroundtest"
)

func generateCertPair(t *testing.T, cn string, notAfter time.Time) (certPEM, keyPEM []byte) {
	t.Helper()
	priv, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	tmpl := &x509.Certificate{
		SerialNumber: big.NewInt(1),
		Subject:      pkix.Name{CommonName: cn},
		NotBefore:    notAfter.Add(-24 * time.Hour),
		NotAfter:     notAfter,
		KeyUsage:     x509.KeyUsageKeyEncipherment | x509.KeyUsageDigitalSignature,
		ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
		IPAddresses:  []net.IP{net.ParseIP("127.0.0.1")},
		DNSNames:     []string{"localhost"},
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &priv.PublicKey, priv)
	if err != nil {
		t.Fatal(err)
	}
	keyDER, err := x509.MarshalECPrivateKey(priv)
	if err != nil {
		t.Fatal(err)
	}
	certPEM = pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der})
	keyPEM = pem.EncodeToMemory(&pem.Block{Type: "EC PRIVATE KEY", Bytes: keyDER})
	return certPEM, keyPEM
}

func writeFile(t *testing.T, fsys vfs.FS, path string, data []byte) {
	t.Helper()
	_ = fsys.Remove(path)
	f, err := fsys.Create(path)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.Write(data); err != nil {
		_ = f.Close()
		t.Fatal(err)
	}
	if err := f.Close(); err != nil {
		t.Fatal(err)
	}
}

func TestOpenValidatesAndBuildsTLS12AEADConfig(t *testing.T) {
	fsys := vfs.NewMem()
	exp := time.Date(2028, 1, 2, 3, 4, 5, 0, time.UTC)
	certA, keyA := generateCertPair(t, "a", exp)
	_, keyB := generateCertPair(t, "b", exp.Add(time.Hour))

	if _, err := Open(nil, "cert.pem", "key.pem", nil); err == nil {
		t.Fatal("Open(nil fs) succeeded")
	}
	if _, err := Open(fsys, "cert.pem", "", nil); err == nil {
		t.Fatal("Open(empty keyPath) succeeded")
	}
	if _, err := Open(fsys, "missing.pem", "key.pem", nil); err == nil {
		t.Fatal("Open(missing cert) succeeded")
	}

	writeFile(t, fsys, "cert.pem", certA)
	writeFile(t, fsys, "key.pem", keyB)
	if _, err := Open(fsys, "cert.pem", "key.pem", nil); err == nil {
		t.Fatal("Open(mismatched key pair) succeeded")
	} else if strings.Contains(err.Error(), string(keyB[:20])) {
		t.Fatalf("Open error leaked key bytes: %v", err)
	}

	writeFile(t, fsys, "huge.pem", bytes.Repeat([]byte("A"), maxPEMBytes+1))
	if _, err := Open(fsys, "huge.pem", "key.pem", nil); err == nil {
		t.Fatal("Open(oversized cert) succeeded")
	}

	writeFile(t, fsys, "key.pem", keyA)
	r, err := Open(fsys, "cert.pem", "key.pem", nil)
	if err != nil {
		t.Fatalf("Open valid pair: %v", err)
	}
	gotExp := r.CertExpiry()
	if len(gotExp) != 1 || gotExp[0].Certificate != "server" || !gotExp[0].NotAfter.Equal(exp) {
		t.Fatalf("CertExpiry = %+v, want server at %v", gotExp, exp)
	}
	cfg := r.TLSConfig()
	if cfg.MinVersion != tls.VersionTLS12 {
		t.Fatalf("MinVersion = %#x, want TLS 1.2", cfg.MinVersion)
	}
	wantProtos := []string{"h2", "http/1.1"}
	if len(cfg.NextProtos) != len(wantProtos) || cfg.NextProtos[0] != wantProtos[0] || cfg.NextProtos[1] != wantProtos[1] {
		t.Fatalf("NextProtos = %v, want %v", cfg.NextProtos, wantProtos)
	}
	if len(cfg.CipherSuites) != 6 {
		t.Fatalf("CipherSuites len = %d, want 6 ECDHE AEAD suites", len(cfg.CipherSuites))
	}
	for _, id := range cfg.CipherSuites {
		name := tls.CipherSuiteName(id)
		if !strings.Contains(name, "ECDHE") || (!strings.Contains(name, "GCM") && !strings.Contains(name, "CHACHA20_POLY1305")) {
			t.Fatalf("unexpected non-ECDHE-AEAD cipher suite: %s", name)
		}
	}
}

func TestReloadSkipsUnchangedLogsTransitionsAndRunsPeriodically(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		fsys := vfs.NewMem()
		base := time.Date(2027, 6, 1, 0, 0, 0, 0, time.UTC)
		expA := base.Add(24 * time.Hour)
		expB := base.Add(48 * time.Hour)
		certA, keyA := generateCertPair(t, "a", expA)
		certB, keyB := generateCertPair(t, "b", expB)
		writeFile(t, fsys, "cert.pem", certA)
		writeFile(t, fsys, "key.pem", keyA)

		var logBuf bytes.Buffer
		logger := logging.New(&logBuf, slog.LevelInfo)
		r, err := Open(fsys, "cert.pem", "key.pem", logger)
		if err != nil {
			t.Fatalf("Open: %v", err)
		}
		initialPtr := r.cert.Load()

		// Unchanged bytes keep the exact same active certificate pointer.
		if !r.Reload(t.Context()) {
			t.Fatal("Reload(unchanged) = false")
		}
		if r.cert.Load() != initialPtr {
			t.Fatal("Reload(unchanged) replaced active certificate pointer")
		}

		// Mismatched cert/key keeps old pair and logs tls_reload_failing once.
		writeFile(t, fsys, "cert.pem", certB)
		if r.Reload(t.Context()) {
			t.Fatal("Reload(mismatched) = true")
		}
		if r.Reload(t.Context()) {
			t.Fatal("second Reload(mismatched) = true")
		}
		if r.cert.Load() != initialPtr {
			t.Fatal("failed reload replaced active certificate")
		}
		if got := strings.Count(logBuf.String(), `"tls_reload_failing"`); got != 1 {
			t.Fatalf("tls_reload_failing count = %d, want 1; log=%s", got, logBuf.String())
		}
		if strings.Contains(logBuf.String(), string(keyA[:20])) {
			t.Fatalf("reload log leaked key bytes")
		}

		// Reverting disk bytes back to the active pair clears failing and logs recovered once.
		writeFile(t, fsys, "cert.pem", certA)
		if !r.Reload(t.Context()) {
			t.Fatal("Reload(reverted to active pair) = false")
		}
		if r.cert.Load() != initialPtr {
			t.Fatal("reverted reload replaced active certificate pointer")
		}
		if got := strings.Count(logBuf.String(), `"tls_reload_recovered"`); got != 1 {
			t.Fatalf("tls_reload_recovered count = %d, want 1; log=%s", got, logBuf.String())
		}

		// Periodic 1-minute maintenance reload swaps in certB/keyB on virtual time.
		clk := clock.NewVirtual(clock.Real{})
		ex := backgroundtest.New(t, clk)
		r.Start(ex, func(err error) { t.Errorf("unexpected reload task failure: %v", err) })
		defer func() {
			if cerr := r.Close(); cerr != nil {
				t.Errorf("Close: %v", cerr)
			}
		}()

		writeFile(t, fsys, "cert.pem", certB)
		writeFile(t, fsys, "key.pem", keyB)
		backgroundtest.RunFor(t, ex, clk, ReloadInterval-time.Nanosecond)
		if r.cert.Load() != initialPtr {
			t.Fatal("reload ran before 1m interval")
		}
		backgroundtest.RunFor(t, ex, clk, time.Nanosecond)
		if r.cert.Load() == initialPtr || len(r.CertExpiry()) != 1 || !r.CertExpiry()[0].NotAfter.Equal(expB) {
			t.Fatalf("after 1m reload, CertExpiry = %+v, want server at %v", r.CertExpiry(), expB)
		}
	})
}

type wallJumpClock struct {
	*clock.Virtual
	wallOffset atomic.Int64
}

func (c *wallJumpClock) WallNow() clock.Wall {
	return c.Virtual.WallNow().Add(time.Duration(c.wallOffset.Load()))
}

func TestPeriodicReloadRunsTwiceAfterBackwardWallJump(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		fsys := vfs.NewMem()
		v := clock.NewVirtual(clock.Real{})
		v.Freeze()
		clk := &wallJumpClock{Virtual: v}
		base := v.WallNow().Time().UTC().Truncate(time.Second)
		certA, keyA := generateCertPair(t, "a", base.Add(24*time.Hour))
		writeFile(t, fsys, "cert.pem", certA)
		writeFile(t, fsys, "key.pem", keyA)

		r, err := Open(fsys, "cert.pem", "key.pem", nil)
		if err != nil {
			t.Fatal(err)
		}
		ex := background.New(background.Options{Clock: clk, Stepped: true})
		t.Cleanup(func() {
			if err := ex.Close(); err != nil {
				t.Errorf("Close executor: %v", err)
			}
		})
		r.Start(ex, func(err error) { t.Errorf("unexpected reload task failure: %v", err) })
		defer func() {
			if cerr := r.Close(); cerr != nil {
				t.Errorf("Close: %v", cerr)
			}
		}()

		clk.wallOffset.Store(-int64(time.Hour))
		if _, err := v.Advance(ReloadInterval - time.Nanosecond); err != nil {
			t.Fatal(err)
		}
		if ran := ex.RunUntilQuiet()[taskName]; ran != 0 {
			t.Fatalf("reload ran %d times before ReloadInterval with -1h wall jump, want 0", ran)
		}
		if _, err := v.Advance(time.Nanosecond); err != nil {
			t.Fatal(err)
		}
		if ran := ex.RunUntilQuiet()[taskName]; ran != 1 {
			t.Fatalf("reload ran %d times at ReloadInterval with -1h wall jump, want 1", ran)
		}
		if _, err := v.Advance(ReloadInterval); err != nil {
			t.Fatal(err)
		}
		if ran := ex.RunUntilQuiet()[taskName]; ran != 1 {
			t.Fatalf("reload ran %d times at second ReloadInterval with -1h wall jump, want 1", ran)
		}
	})
}
