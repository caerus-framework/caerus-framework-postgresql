package cf_postgres

import (
	"encoding/binary"
	"io"
	"net"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// fakePG is a minimal PostgreSQL wire-protocol server for tests that need a
// pgx pool to open, ping, and hold real connections without a database. It
// speaks just enough of protocol 3.0: trust authentication, ReadyForQuery, and
// an EmptyQueryResponse for every simple query (which is what pgx's Ping sends).
//
// Two knobs make slow-database behaviour reproducible without sleeping in the
// code under test:
//
//   - holdStartup: when non-nil, a new connection is accepted but its handshake
//     does not answer until the channel is closed (a dial that hangs).
//   - queryDelay: every simple query waits this long before it is answered (a
//     ping that hangs).
type fakePG struct {
	ln          net.Listener
	holdStartup chan struct{}
	queryDelay  atomic.Int64 // nanoseconds
	accepted    chan struct{}
	inQuery     chan struct{}
	open        atomic.Int32 // client connections currently open
	done        chan struct{}
	closeOnce   sync.Once

	mu    sync.Mutex
	conns []net.Conn
	wg    sync.WaitGroup
}

func startFakePG(t *testing.T, holdStartup chan struct{}) *fakePG {
	t.Helper()
	// "localhost" keeps a literal IP out of the source; the port is what the
	// tests need.
	ln, err := net.Listen("tcp", "localhost:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	f := &fakePG{
		ln:          ln,
		holdStartup: holdStartup,
		accepted:    make(chan struct{}, 64),
		inQuery:     make(chan struct{}, 64),
		done:        make(chan struct{}),
	}
	f.wg.Add(1)
	go f.acceptLoop()
	t.Cleanup(f.close)
	return f
}

func (f *fakePG) port() int {
	return f.ln.Addr().(*net.TCPAddr).Port
}

func (f *fakePG) close() {
	f.closeOnce.Do(func() {
		close(f.done)
		_ = f.ln.Close()
		f.mu.Lock()
		for _, c := range f.conns {
			_ = c.Close()
		}
		f.mu.Unlock()
	})
	f.wg.Wait()
}

func (f *fakePG) acceptLoop() {
	defer f.wg.Done()
	for {
		c, err := f.ln.Accept()
		if err != nil {
			return
		}
		f.mu.Lock()
		f.conns = append(f.conns, c)
		f.mu.Unlock()
		select {
		case f.accepted <- struct{}{}:
		default:
		}
		f.wg.Add(1)
		f.open.Add(1)
		go func() {
			defer f.wg.Done()
			defer f.open.Add(-1)
			defer c.Close()
			f.serve(c)
		}()
	}
}

func (f *fakePG) serve(c net.Conn) {
	// Startup message: Int32 length (including itself) then the payload. The
	// SSLRequest code (80877103) is refused with 'N'; pgx then continues in the
	// clear, though the tests use ssl_mode=disable and never send it.
	for {
		var lenBuf [4]byte
		if _, err := io.ReadFull(c, lenBuf[:]); err != nil {
			return
		}
		n := binary.BigEndian.Uint32(lenBuf[:])
		if n < 8 {
			return
		}
		body := make([]byte, n-4)
		if _, err := io.ReadFull(c, body); err != nil {
			return
		}
		if binary.BigEndian.Uint32(body[:4]) == 80877103 {
			if _, err := c.Write([]byte{'N'}); err != nil {
				return
			}
			continue
		}
		break
	}

	if f.holdStartup != nil {
		select {
		case <-f.holdStartup:
		case <-f.done:
			return
		}
	}

	out := []byte{
		'R', 0, 0, 0, 8, 0, 0, 0, 0, // AuthenticationOk
		'K', 0, 0, 0, 12, 0, 0, 0, 1, 0, 0, 0, 2, // BackendKeyData
		'Z', 0, 0, 0, 5, 'I', // ReadyForQuery (idle)
	}
	if _, err := c.Write(out); err != nil {
		return
	}

	for {
		var hdr [5]byte
		if _, err := io.ReadFull(c, hdr[:]); err != nil {
			return
		}
		size := binary.BigEndian.Uint32(hdr[1:])
		if size > 4 {
			if _, err := io.CopyN(io.Discard, c, int64(size-4)); err != nil {
				return
			}
		}
		switch hdr[0] {
		case 'X':
			return
		case 'Q':
			select {
			case f.inQuery <- struct{}{}:
			default:
			}
			if d := time.Duration(f.queryDelay.Load()); d > 0 {
				select {
				case <-time.After(d):
				case <-f.done:
					return
				}
			}
			resp := []byte{
				'I', 0, 0, 0, 4, // EmptyQueryResponse
				'Z', 0, 0, 0, 5, 'I',
			}
			if _, err := c.Write(resp); err != nil {
				return
			}
		}
	}
}

// waitSignal waits for a signal channel or fails the test after d.
func waitSignal(t *testing.T, ch <-chan struct{}, d time.Duration, what string) {
	t.Helper()
	select {
	case <-ch:
	case <-time.After(d):
		t.Fatalf("timed out after %v waiting for %s", d, what)
	}
}
