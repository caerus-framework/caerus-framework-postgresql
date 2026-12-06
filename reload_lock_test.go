package cf_postgres

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	cf "github.com/caerus-framework/caerus-framework"
	cf_configuration "github.com/caerus-framework/caerus-framework-configuration"
	cf_logs "github.com/caerus-framework/caerus-framework-logs"
	"github.com/jackc/pgx/v5/pgxpool"
)

// These tests pin down the locking contract of pool replacement: building a
// new pool (dial + ping) and draining the old one are slow and must never run
// under the mutex that Pool(), Health() and Metrics() take. Each test makes the
// slow step slow on purpose with fakePG and then requires the readers to stay
// fast. Against an implementation that holds the mutex across the slow step the
// within() guard fails instead of the test hanging.
//
// A config change can reach OnConfigReload by two routes: the file watcher
// (asynchronous) or an explicit conf.Reload. Whichever loads the file first
// notifies the owner; the other sees an unchanged value and does nothing. So
// conf.Reload returning does not mean the pool was swapped, and the tests wait
// for the swap itself (awaitNewPool / awaitPort) instead.

const (
	// readerBudget is how long a reader may take while a slow step is in flight.
	// It is far below the slow steps (seconds) and far above a mutex handoff.
	readerBudget = time.Second
	// slowStep is how long the fake server stalls when a test wants a slow ping.
	slowStep = 1500 * time.Millisecond
)

// within runs fn and fails the test if it does not finish inside d. The
// goroutine is left to finish on its own so a failure is reported, not a hang.
func within(t *testing.T, d time.Duration, what string, fn func()) {
	t.Helper()
	done := make(chan struct{})
	go func() {
		defer close(done)
		fn()
	}()
	select {
	case <-done:
	case <-time.After(d):
		t.Fatalf("%s did not finish within %v: a reader is blocked behind a slow pool step", what, d)
	}
}

type reloadHarness struct {
	p    *CFPostgres
	conf *cf_configuration.Configuration
	path string
}

func writePGConfig(t *testing.T, path string, port int) {
	t.Helper()
	body := fmt.Sprintf(`{"host":"localhost","port":%d,"user":"u","database":"d","ssl_mode":"disable","max_conns":2}`, port)
	if err := os.WriteFile(path, []byte(body), 0o644); err != nil {
		t.Fatalf("write config: %v", err)
	}
}

// newReloadHarness brings up a framework with a real configuration component
// and a postgres component bound to a file source that points at first.
func newReloadHarness(t *testing.T, first *fakePG, pingTimeout time.Duration) *reloadHarness {
	t.Helper()
	path := filepath.Join(t.TempDir(), "postgresql.json")
	writePGConfig(t, path, first.port())

	fw := cf.New()
	for _, c := range []cf.CaerusComponent{
		cf_logs.New(cf_logs.WithWriter(io.Discard)),
		cf_configuration.New(),
	} {
		if err := fw.AddComponent(c); err != nil {
			t.Fatalf("AddComponent: %v", err)
		}
	}
	p := New(WithConfigSource("postgresql", path), WithPingTimeout(pingTimeout))
	if err := fw.AddComponent(p); err != nil {
		t.Fatalf("AddComponent: %v", err)
	}
	if err := fw.Initialize(context.Background()); err != nil {
		t.Fatalf("Initialize: %v", err)
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		_ = fw.Shutdown(ctx)
	})
	conf, ok := cf.Get[*cf_configuration.Configuration](fw)
	if !ok {
		t.Fatal("configuration component missing")
	}
	return &reloadHarness{p: p, conf: conf, path: path}
}

// pointAt rewrites the config file so the next reload targets srv, and nudges
// the configuration component in case the file watcher has not fired yet.
func (h *reloadHarness) pointAt(t *testing.T, srv *fakePG) {
	t.Helper()
	writePGConfig(t, h.path, srv.port())
	go func() { _ = h.conf.Reload("postgresql") }()
}

// awaitNewPool waits for Pool() to return something other than old. The wait is
// guarded so an implementation that blocks Pool() reports a failure.
func (h *reloadHarness) awaitNewPool(t *testing.T, old *pgxpool.Pool, d time.Duration) *pgxpool.Pool {
	t.Helper()
	got := make(chan *pgxpool.Pool, 1)
	go func() {
		for {
			if p := h.p.Pool(); p != nil && p != old {
				got <- p
				return
			}
			time.Sleep(10 * time.Millisecond)
		}
	}()
	select {
	case p := <-got:
		return p
	case <-time.After(d):
		t.Fatalf("Pool() did not switch to a new pool within %v", d)
		return nil
	}
}

// awaitPort waits for the live pool to point at srv.
func (h *reloadHarness) awaitPort(t *testing.T, srv *fakePG, d time.Duration) {
	t.Helper()
	want := uint16(srv.port())
	deadline := time.Now().Add(d)
	for time.Now().Before(deadline) {
		if p := h.p.Pool(); p != nil && p.Config().ConnConfig.Port == want {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("pool did not switch to port %d within %v", want, d)
}

func drain(ch chan struct{}) {
	for {
		select {
		case <-ch:
		default:
			return
		}
	}
}

// A reload whose dial hangs must leave Pool(), Health() and Metrics() on the
// previous, working pool instead of queueing them behind the dial.
func TestReloadDoesNotBlockReadersWhileDialing(t *testing.T) {
	a := startFakePG(t, nil)
	hold := make(chan struct{})
	b := startFakePG(t, hold)
	h := newReloadHarness(t, a, 10*time.Second)
	before := h.p.Pool()
	if before == nil {
		t.Fatal("Pool() nil after Init")
	}

	h.pointAt(t, b)
	waitSignal(t, b.accepted, 5*time.Second, "the reload to start dialing the new server")

	within(t, readerBudget, "Pool/Health/Metrics during a slow dial", func() {
		if got := h.p.Pool(); got != before {
			t.Errorf("Pool() changed before the new pool was ready")
		}
		if err := h.p.Health(context.Background()); err != nil {
			t.Errorf("Health during reload = %v, want nil (previous pool is healthy)", err)
		}
		if len(h.p.Metrics()) == 0 {
			t.Errorf("Metrics returned nothing during reload")
		}
	})

	close(hold)
	after := h.awaitNewPool(t, before, 10*time.Second)
	if after == before {
		t.Fatal("Pool() did not change after the dial was released")
	}
	if err := h.p.Health(context.Background()); err != nil {
		t.Fatalf("Health after reload: %v", err)
	}
}

// A connection that stays checked out of the old pool delays only the old
// pool's own close. The new pool is installed and serves immediately.
func TestReloadDoesNotWaitForCheckedOutConnectionOnOldPool(t *testing.T) {
	a := startFakePG(t, nil)
	b := startFakePG(t, nil)
	h := newReloadHarness(t, a, 10*time.Second)
	old := h.p.Pool()

	conn, err := old.Acquire(context.Background())
	if err != nil {
		t.Fatalf("Acquire on old pool: %v", err)
	}
	released := false
	t.Cleanup(func() {
		if !released {
			conn.Release()
		}
	})

	h.pointAt(t, b)
	fresh := h.awaitNewPool(t, old, 5*time.Second)
	if fresh == old {
		t.Fatal("Pool() still returns the old pool")
	}
	within(t, readerBudget, "Health on the new pool", func() {
		if err := h.p.Health(context.Background()); err != nil {
			t.Errorf("Health after reload: %v", err)
		}
	})

	// The old pool must still be draining, not closed under the held conn.
	drained := make(chan struct{})
	go func() { h.p.closeWG.Wait(); close(drained) }()
	select {
	case <-drained:
		t.Fatal("old pool finished closing while a connection was still checked out")
	case <-time.After(200 * time.Millisecond):
	}

	conn.Release()
	released = true
	waitSignal(t, drained, 5*time.Second, "the old pool to finish closing after the connection was returned")
}

// The degraded-mode reconnect loop ticks even while the database is healthy.
// Its liveness ping must not run under the mutex readers take.
func TestReconnectPingDoesNotBlockReaders(t *testing.T) {
	a := startFakePG(t, nil)
	h := newReloadHarness(t, a, 10*time.Second)

	drain(a.inQuery)
	a.queryDelay.Store(int64(slowStep))
	done := make(chan bool, 1)
	go func() { done <- h.p.reconnectOnce() }()
	waitSignal(t, a.inQuery, 5*time.Second, "the reconnect ping to reach the server")

	within(t, readerBudget, "Pool/Metrics during a slow reconnect ping", func() {
		if h.p.Pool() == nil {
			t.Errorf("Pool() nil during reconnect ping")
		}
		if len(h.p.Metrics()) == 0 {
			t.Errorf("Metrics returned nothing during reconnect ping")
		}
	})

	select {
	case ok := <-done:
		if !ok {
			t.Fatal("reconnectOnce = false, want true (server answered)")
		}
	case <-time.After(10 * time.Second):
		t.Fatal("reconnectOnce did not finish")
	}
}

// When the database is unreachable, the reconnect loop builds a replacement
// pool; that dial must not hold readers either.
func TestReconnectDialDoesNotBlockReaders(t *testing.T) {
	a := startFakePG(t, nil)
	hold := make(chan struct{})
	b := startFakePG(t, hold)
	h := newReloadHarness(t, a, 10*time.Second)

	// Point the component's pool config at b, then take a away so the current
	// pool's ping fails and reconnectOnce takes the rebuild path.
	h.p.mu.Lock()
	cfg := h.p.poolConfig.Copy()
	cfg.ConnConfig.Port = uint16(b.port())
	h.p.poolConfig = cfg
	h.p.mu.Unlock()
	a.close()

	done := make(chan bool, 1)
	go func() { done <- h.p.reconnectOnce() }()
	waitSignal(t, b.accepted, 5*time.Second, "reconnect to dial the replacement server")

	within(t, readerBudget, "Pool/Metrics during a slow reconnect dial", func() {
		_ = h.p.Pool()
		_ = h.p.Metrics()
	})

	close(hold)
	select {
	case ok := <-done:
		if !ok {
			t.Fatal("reconnectOnce = false, want true once the replacement answers")
		}
	case <-time.After(10 * time.Second):
		t.Fatal("reconnectOnce did not finish")
	}
	if err := h.p.Health(context.Background()); err != nil {
		t.Fatalf("Health after reconnect: %v", err)
	}
}

// Shutdown must close the pool outside the mutex and honor its context when a
// checked-out connection keeps the pool from closing.
func TestShutdownHonorsContextAndDoesNotBlockReaders(t *testing.T) {
	a := startFakePG(t, nil)
	h := newReloadHarness(t, a, 10*time.Second)
	conn, err := h.p.Pool().Acquire(context.Background())
	if err != nil {
		t.Fatalf("Acquire: %v", err)
	}
	released := false
	t.Cleanup(func() {
		if !released {
			conn.Release()
		}
	})

	ctx, cancel := context.WithTimeout(context.Background(), 500*time.Millisecond)
	defer cancel()
	shutdownDone := make(chan error, 1)
	go func() { shutdownDone <- h.p.Shutdown(ctx) }()

	// While Shutdown waits for the held connection, readers must not queue.
	time.Sleep(100 * time.Millisecond)
	within(t, readerBudget, "Pool/Health while Shutdown waits on the pool", func() {
		if h.p.Pool() != nil {
			t.Errorf("Pool() should be nil once Shutdown has started")
		}
		if err := h.p.Health(context.Background()); err == nil {
			t.Errorf("Health after Shutdown began = nil, want an error")
		}
	})

	select {
	case err := <-shutdownDone:
		if !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("Shutdown = %v, want an error wrapping context.DeadlineExceeded", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("Shutdown ignored its context and kept waiting on the held connection")
	}

	conn.Release()
	released = true
	drained := make(chan struct{})
	go func() { h.p.closeWG.Wait(); close(drained) }()
	waitSignal(t, drained, 5*time.Second, "the pool to finish closing after the connection was returned")
}

// A reload that is still dialing when Shutdown runs must not install its pool
// afterwards, and must close it instead of leaking connections.
func TestShutdownDuringReloadClosesNewPool(t *testing.T) {
	a := startFakePG(t, nil)
	hold := make(chan struct{})
	b := startFakePG(t, hold)
	h := newReloadHarness(t, a, 10*time.Second)

	h.pointAt(t, b)
	waitSignal(t, b.accepted, 5*time.Second, "the reload to start dialing")

	within(t, 5*time.Second, "Shutdown while a reload is dialing", func() {
		if err := h.p.Shutdown(context.Background()); err != nil {
			t.Errorf("Shutdown: %v", err)
		}
	})

	close(hold)
	deadline := time.Now().Add(5 * time.Second)
	for b.open.Load() != 0 {
		if time.Now().After(deadline) {
			t.Fatalf("%d connection(s) to the new server still open: the pool built during Shutdown leaked", b.open.Load())
		}
		time.Sleep(20 * time.Millisecond)
	}
	if h.p.Pool() != nil {
		t.Fatal("Pool() non-nil: reload installed a pool after Shutdown")
	}
}

// Readers hammer the component while the pool is swapped back and forth. Run
// with -race: it fails on a data race or a deadlock between reload, reconnect,
// readers and Shutdown. Health is not asserted while swapping: a call that
// grabbed the pool just before a swap may legitimately see it closed.
func TestConcurrentReadersDuringRepeatedReloads(t *testing.T) {
	a := startFakePG(t, nil)
	b := startFakePG(t, nil)
	h := newReloadHarness(t, a, 10*time.Second)

	stop := make(chan struct{})
	var wg sync.WaitGroup
	for range 8 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				select {
				case <-stop:
					return
				default:
				}
				_ = h.p.Pool()
				_ = h.p.Metrics()
				_ = h.p.Health(context.Background())
			}
		}()
	}

	targets := []*fakePG{b, a, b, a, b, a}
	for _, srv := range targets {
		h.pointAt(t, srv)
		h.awaitPort(t, srv, 10*time.Second)
	}
	// reconnectOnce shares the replacement path with reload.
	for range 3 {
		within(t, 10*time.Second, "reconnectOnce", func() { h.p.reconnectOnce() })
	}
	close(stop)
	wg.Wait()

	if err := h.p.Health(context.Background()); err != nil {
		t.Fatalf("Health after the reload storm: %v", err)
	}
}

func writeDegradedPGConfig(t *testing.T, path string, port int) {
	t.Helper()
	body := fmt.Sprintf(`{"host":"localhost","port":%d,"user":"u","database":"d","ssl_mode":"disable","max_conns":2,"degraded_mode":true,"health_when_degraded":"ready"}`, port)
	if err := os.WriteFile(path, []byte(body), 0o644); err != nil {
		t.Fatalf("write config: %v", err)
	}
}

// closedPort returns a local port nothing listens on.
func closedPort(t *testing.T) int {
	t.Helper()
	ln, err := net.Listen("tcp", "localhost:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	port := ln.Addr().(*net.TCPAddr).Port
	_ = ln.Close()
	return port
}

// A reload that cannot reach its server is rejected, and a rejected reload must
// not change degraded_mode or health_when_degraded. The old code wrote both
// before the ping, so a rejected config with health_when_degraded=ready would
// have made /readyz report ready the next time the database was down.
func TestRejectedReloadLeavesDegradedUntouched(t *testing.T) {
	a := startFakePG(t, nil)
	h := newReloadHarness(t, a, 2*time.Second)
	before := h.p.Pool()
	degraded, health := h.p.degradedPolicy()
	if degraded || health != "not_ready" {
		t.Fatalf("test needs degraded mode off at start, got %v %q", degraded, health)
	}

	writeDegradedPGConfig(t, h.path, closedPort(t))
	if err := h.conf.Reload("postgresql"); err != nil {
		t.Fatalf("conf.Reload: %v", err)
	}
	// Whichever of the watcher or Reload delivered the change, this runs after
	// the new value is loaded and is serialized with any in-flight attempt.
	h.p.OnConfigReload("postgresql", nil)

	if h.p.Pool() != before {
		t.Fatal("rejected reload replaced the pool")
	}
	degraded, health = h.p.degradedPolicy()
	if degraded || health != "not_ready" {
		t.Fatalf("rejected reload leaked settings: degraded %v health %q", degraded, health)
	}
	if err := h.p.Health(context.Background()); err != nil {
		t.Fatalf("Health after rejected reload: %v", err)
	}
}

// The same settings are committed when the reload succeeds, together with the
// pool that was built from them.
func TestAcceptedReloadCommitsDegraded(t *testing.T) {
	a := startFakePG(t, nil)
	b := startFakePG(t, nil)
	h := newReloadHarness(t, a, 3*time.Second)
	before := h.p.Pool()

	writeDegradedPGConfig(t, h.path, b.port())
	go func() { _ = h.conf.Reload("postgresql") }()
	h.awaitNewPool(t, before, 10*time.Second)

	degraded, health := h.p.degradedPolicy()
	if !degraded || health != "ready" {
		t.Fatalf("accepted reload did not commit settings: degraded %v health %q", degraded, health)
	}
	if err := h.p.Health(context.Background()); err != nil {
		t.Fatalf("Health after accepted reload: %v", err)
	}
}
