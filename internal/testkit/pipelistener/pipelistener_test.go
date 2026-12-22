package pipelistener

import (
	"context"
	"errors"
	"io"
	"net"
	"sync"
	"testing"
	"testing/synctest"
)

func TestListenerLifecycle(t *testing.T) {
	t.Run("DialAfterCloseReturnsErrClosed", func(t *testing.T) {
		ln := New()
		if err := ln.Close(); err != nil {
			t.Fatalf("Close = %v, want nil", err)
		}
		if err := ln.Close(); err != nil {
			t.Fatalf("second Close = %v, want nil", err)
		}
		conn, err := ln.Dial(t.Context())
		if !errors.Is(err, net.ErrClosed) || conn != nil {
			t.Fatalf("Dial after Close = (%v, %v), want (nil, net.ErrClosed)", conn, err)
		}
		acc, err := ln.Accept()
		if !errors.Is(err, net.ErrClosed) || acc != nil {
			t.Fatalf("Accept after Close = (%v, %v), want (nil, net.ErrClosed)", acc, err)
		}
	})

	t.Run("DialCanceledContext", func(t *testing.T) {
		ln := New()
		defer func() { _ = ln.Close() }()
		ctx, cancel := context.WithCancel(t.Context())
		cancel()
		conn, err := ln.Dial(ctx)
		if !errors.Is(err, context.Canceled) || conn != nil {
			t.Fatalf("Dial with canceled context = (%v, %v), want (nil, context.Canceled)", conn, err)
		}
	})

	t.Run("CloseDrainsQueuedConnsWithoutClosingAccepted", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			ln := New()
			acceptedClient, err := ln.Dial(t.Context())
			if err != nil {
				t.Fatalf("first Dial = %v, want nil", err)
			}
			defer func() { _ = acceptedClient.Close() }()

			acceptedSrv, err := ln.Accept()
			if err != nil {
				t.Fatalf("Accept = %v, want nil", err)
			}
			defer func() { _ = acceptedSrv.Close() }()

			// Queue two unaccepted connections before Close to verify that Dial
			// does not block behind unaccepted connections and Close closes the
			// entire queue.
			queued1, err := ln.Dial(t.Context())
			if err != nil {
				t.Fatalf("second Dial = %v, want nil", err)
			}
			defer func() { _ = queued1.Close() }()

			dialErr := make(chan error, 1)
			dialConn := make(chan net.Conn, 1)
			go func() {
				c, derr := ln.Dial(t.Context())
				dialConn <- c
				dialErr <- derr
			}()
			synctest.Wait()

			if err := ln.Close(); err != nil {
				t.Fatalf("Close = %v, want nil", err)
			}
			if derr := <-dialErr; derr != nil {
				t.Fatalf("third Dial = %v, want nil", derr)
			}
			queued2 := <-dialConn
			defer func() { _ = queued2.Close() }()

			for i, c := range []net.Conn{queued1, queued2} {
				var buf [1]byte
				if n, rerr := c.Read(buf[:]); n != 0 || !errors.Is(rerr, io.EOF) {
					t.Fatalf("queued[%d].Read = (%d, %v), want (0, io.EOF)", i, n, rerr)
				}
			}

			// The connection accepted before Close stays open.
			writeErr := make(chan error, 1)
			go func() {
				_, werr := acceptedSrv.Write([]byte("ok"))
				writeErr <- werr
			}()
			var got [2]byte
			if _, rerr := io.ReadFull(acceptedClient, got[:]); rerr != nil {
				t.Fatalf("acceptedClient.ReadFull = %v, want nil", rerr)
			}
			if werr := <-writeErr; werr != nil {
				t.Fatalf("acceptedSrv.Write = %v, want nil", werr)
			}
			if string(got[:]) != "ok" {
				t.Fatalf("acceptedClient got %q, want %q", string(got[:]), "ok")
			}
		})
	})

	t.Run("CloseUnblocksAllAcceptWaiters", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			ln := New()
			errs := make(chan error, 2)
			var wg sync.WaitGroup
			for range 2 {
				wg.Go(func() {
					_, err := ln.Accept()
					errs <- err
				})
			}
			synctest.Wait()

			if err := ln.Close(); err != nil {
				t.Fatalf("Close = %v, want nil", err)
			}
			wg.Wait()
			close(errs)
			for err := range errs {
				if !errors.Is(err, net.ErrClosed) {
					t.Fatalf("Accept error after Close = %v, want net.ErrClosed", err)
				}
			}
		})
	})

	t.Run("AcceptWakesOnDialAndServesFIFO", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			ln := New()
			defer func() { _ = ln.Close() }()

			firstSrv := make(chan net.Conn, 1)
			firstErr := make(chan error, 1)
			go func() {
				srv, err := ln.Accept()
				firstSrv <- srv
				firstErr <- err
			}()
			synctest.Wait()

			c1, err := ln.Dial(t.Context())
			if err != nil {
				t.Fatalf("Dial 1 = %v, want nil", err)
			}
			defer func() { _ = c1.Close() }()
			c2, err := ln.Dial(t.Context())
			if err != nil {
				t.Fatalf("Dial 2 = %v, want nil", err)
			}
			defer func() { _ = c2.Close() }()

			if err := <-firstErr; err != nil {
				t.Fatalf("first Accept = %v, want nil", err)
			}
			s1 := <-firstSrv
			defer func() { _ = s1.Close() }()

			s2, err := ln.Accept()
			if err != nil {
				t.Fatalf("second Accept = %v, want nil", err)
			}
			defer func() { _ = s2.Close() }()

			var wg sync.WaitGroup
			writeErrs := make(chan error, 2)
			for _, pair := range []struct {
				srv net.Conn
				msg string
			}{{s1, "1"}, {s2, "2"}} {
				wg.Go(func() {
					_, werr := pair.srv.Write([]byte(pair.msg))
					writeErrs <- werr
				})
			}

			var b1, b2 [1]byte
			if _, rerr := io.ReadFull(c1, b1[:]); rerr != nil {
				t.Fatalf("c1.ReadFull = %v, want nil", rerr)
			}
			if _, rerr := io.ReadFull(c2, b2[:]); rerr != nil {
				t.Fatalf("c2.ReadFull = %v, want nil", rerr)
			}
			wg.Wait()
			close(writeErrs)
			for werr := range writeErrs {
				if werr != nil {
					t.Fatalf("write err = %v, want nil", werr)
				}
			}
			if string(b1[:]) != "1" || string(b2[:]) != "2" {
				t.Fatalf("received (%q, %q), want (\"1\", \"2\")", string(b1[:]), string(b2[:]))
			}
		})
	})
}
