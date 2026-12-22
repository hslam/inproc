// Copyright (c) 2026 Meng Huang (mhboy@outlook.com)
// This package is licensed under a MIT license that can be found in the LICENSE file.

package inproc

import (
	"errors"
	"io"
	"math/rand"
	"net"
	"os"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func deadlinePair(t *testing.T) (*conn, net.Conn) {
	t.Helper()
	l, err := Listen(t.Name())
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	var peer net.Conn
	accepted := make(chan error, 1)
	go func() {
		var err error
		peer, err = l.Accept()
		accepted <- err
	}()
	c, err := Dial(t.Name())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { c.Close() })
	if err := <-accepted; err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { peer.Close() })
	return c.(*conn), peer
}

type ioResult struct {
	n   int
	err error
}

func asyncIO(op func([]byte) (int, error), b []byte) <-chan ioResult {
	done := make(chan ioResult, 1)
	go func() {
		n, err := op(b)
		done <- ioResult{n, err}
	}()
	return done
}

func checkIO(t *testing.T, done <-chan ioResult, n int, err error) {
	t.Helper()
	timer := time.NewTimer(5 * time.Second)
	defer timer.Stop()
	select {
	case r := <-done:
		if r.n != n || !errors.Is(r.err, err) {
			t.Fatalf("got (%d, %v), want (%d, %v)", r.n, r.err, n, err)
		}
	case <-timer.C:
		t.Fatal("I/O still blocked")
	}
}

func waitSleepers(t *testing.T, s *sleeper, n int32) {
	t.Helper()
	until := time.Now().Add(5 * time.Second)
	for atomic.LoadInt32(&s.n) != n {
		if time.Now().After(until) {
			t.Fatalf("got %d waiters, want %d", atomic.LoadInt32(&s.n), n)
		}
		runtime.Gosched()
	}
}

func TestDeadline(t *testing.T) {
	c, peer := deadlinePair(t)
	buf := make([]byte, 1)
	r := asyncIO(c.Read, buf)
	w := asyncIO(c.Write, []byte("x"))
	waitSleepers(t, &c.r.pipe.readers, 1)
	waitSleepers(t, &c.w.r.pipe.done, 1)
	if err := c.SetDeadline(time.Now().Add(time.Hour)); err != nil {
		t.Fatal(err)
	}
	until := time.Now().UTC().Add(20 * time.Millisecond)
	if err := c.SetDeadline(until); err != nil {
		t.Fatal(err)
	}
	checkIO(t, r, 0, os.ErrDeadlineExceeded)
	checkIO(t, w, 0, os.ErrDeadlineExceeded)
	if time.Now().Before(until) {
		t.Fatal("I/O timed out early")
	}

	// Extend only the read deadline. The write deadline is still expired.
	if err := c.SetReadDeadline(time.Now().Add(time.Hour)); err != nil {
		t.Fatal(err)
	}
	checkIO(t, asyncIO(c.Write, []byte("y")), 0, os.ErrDeadlineExceeded)
	w = asyncIO(peer.Write, []byte("z"))
	checkIO(t, asyncIO(c.Read, buf), 1, nil)
	checkIO(t, w, 1, nil)
	if buf[0] != 'z' {
		t.Fatalf("read %q after extending deadline", buf)
	}
}

// TestClearDeadline clears a live deadline while Read and Write are blocked.
// Clearing must stop both timers, clear both deadlines, and let the I/O complete.
// The second iteration starts from an expired deadline to cover a nonzero epoch.
func TestClearDeadline(t *testing.T) {
	c, peer := deadlinePair(t)
	for _, until := range []time.Time{{}, time.Now().Add(-time.Second)} {
		if err := c.SetDeadline(until); err != nil {
			t.Fatal(err)
		}
		if err := c.SetDeadline(time.Now().Add(time.Hour)); err != nil {
			t.Fatal(err)
		}
		readTimer, writeTimer := c.r.pipe.rd.timer, c.w.r.pipe.wd.timer
		if readTimer == nil || writeTimer == nil {
			t.Fatal("expected both read and write deadline timers")
		}
		read := asyncIO(c.Read, make([]byte, 1))
		write := asyncIO(c.Write, []byte("x"))
		waitSleepers(t, &c.r.pipe.readers, 1)
		waitSleepers(t, &c.w.r.pipe.done, 1)
		// Clear twice. The first clears the live deadline, and the second
		// runs when no deadline is set.
		for i := 0; i < 2; i++ {
			if err := c.SetDeadline(time.Time{}); err != nil {
				t.Fatal(err)
			}
			// Stop returns false when a timer has already stopped or fired.
			// With an hour left, false means clearing stopped it and left it stopped.
			if readTimer.Stop() {
				t.Fatal("read deadline timer still running after clear")
			}
			if writeTimer.Stop() {
				t.Fatal("write deadline timer still running after clear")
			}
			if v := c.r.pipe.rd.load(); v != nil && !v.at.IsZero() {
				t.Fatalf("read deadline still set to %v after clear", v.at)
			}
			if v := c.w.r.pipe.wd.load(); v != nil && !v.at.IsZero() {
				t.Fatalf("write deadline still set to %v after clear", v.at)
			}
		}
		checkIO(t, asyncIO(peer.Write, []byte("y")), 1, nil)
		checkIO(t, asyncIO(peer.Read, make([]byte, 1)), 1, nil)
		checkIO(t, read, 1, nil)
		checkIO(t, write, 1, nil)
	}
}

// TestExpiredDeadlineTimers sets an expired deadline on a connection with an
// active read timer and no write timer. It must stop the read timer, create
// no write timer, and time out both Read and Write.
func TestExpiredDeadlineTimers(t *testing.T) {
	c, _ := deadlinePair(t)
	if err := c.SetReadDeadline(time.Now().Add(time.Hour)); err != nil {
		t.Fatal(err)
	}
	readTimer := c.r.pipe.rd.timer
	if readTimer == nil {
		t.Fatal("expected a read deadline timer")
	}
	if err := c.SetDeadline(time.Now().Add(-time.Second)); err != nil {
		t.Fatal(err)
	}
	if readTimer.Stop() {
		t.Fatal("read timer still running after setting an expired deadline")
	}
	if c.w.r.pipe.wd.timer != nil {
		t.Fatal("created a timer for an expired write deadline")
	}
	checkIO(t, asyncIO(c.Read, make([]byte, 1)), 0, os.ErrDeadlineExceeded)
	checkIO(t, asyncIO(c.Write, []byte("x")), 0, os.ErrDeadlineExceeded)
}

func TestWriteDeadlineReset(t *testing.T) {
	c, peer := deadlinePair(t)
	buf := make([]byte, 1)
	first := asyncIO(c.Write, []byte("xy"))
	checkIO(t, asyncIO(peer.Read, buf), 1, nil)
	if buf[0] != 'x' {
		t.Fatalf("read %q before timeout", buf)
	}
	var queued [4]<-chan ioResult
	for i := range queued {
		queued[i] = asyncIO(c.Write, []byte("q"))
	}
	waitSleepers(t, &c.w.r.pipe.turn, int32(len(queued)))
	if err := c.SetWriteDeadline(time.Now().Add(-time.Second)); err != nil {
		t.Fatal(err)
	}
	if err := c.SetWriteDeadline(time.Time{}); err != nil {
		t.Fatal(err)
	}
	// Keep the new write blocked until all expired writes have returned.
	next := asyncIO(c.Write, []byte("z"))
	checkIO(t, first, 1, os.ErrDeadlineExceeded)
	for _, w := range queued {
		checkIO(t, w, 0, os.ErrDeadlineExceeded)
	}
	checkIO(t, asyncIO(peer.Read, buf), 1, nil)
	checkIO(t, next, 1, nil)
	if buf[0] != 'z' {
		t.Fatalf("read stale byte %q after clearing deadline", buf)
	}
}

func TestCloseWithDeadline(t *testing.T) {
	c, peer := deadlinePair(t)
	if err := c.SetDeadline(time.Now().Add(time.Hour)); err != nil {
		t.Fatal(err)
	}
	var pending [6]<-chan ioResult
	for i := range pending {
		if i%2 == 0 {
			pending[i] = asyncIO(c.Read, make([]byte, 1))
		} else {
			pending[i] = asyncIO(c.Write, []byte("x"))
		}
	}
	waitSleepers(t, &c.r.pipe.readers, 3)
	waitSleepers(t, &c.w.r.pipe.done, 1)
	waitSleepers(t, &c.w.r.pipe.turn, 2)
	if err := c.Close(); err != nil {
		t.Fatal(err)
	}
	for _, done := range pending {
		checkIO(t, done, 0, io.ErrClosedPipe)
	}
	checkIO(t, asyncIO(peer.Read, make([]byte, 1)), 0, io.EOF)
	if err := c.SetDeadline(time.Time{}); !errors.Is(err, net.ErrClosed) {
		t.Fatalf("SetDeadline after Close returned %v", err)
	}
}

// Record p.busy when Cond.Wait reacquires the lock, before the
// waiting writer can claim the writer slot.
type handoffLocker struct {
	sync.Locker
	p     *pipe
	state uint32
}

func (l *handoffLocker) Lock() {
	l.Locker.Lock()
	l.state = atomic.LoadUint32(&l.p.busy)
}

func TestWriterHandoff(t *testing.T) {
	c, peer := deadlinePair(t)
	l := &handoffLocker{Locker: &c.w.r.pipe.turn.mu, p: &c.w.r.pipe}
	c.w.r.pipe.turn.c.L = l
	// The next write reaches writeBurst, triggering a handoff to the queued writer.
	c.w.r.pipe.generation = writeBurst - 1
	first := asyncIO(c.Write, []byte("a"))
	waitSleepers(t, &c.w.r.pipe.done, 1)
	next := asyncIO(c.Write, []byte("b"))
	waitSleepers(t, &c.w.r.pipe.turn, 1)
	var buf [2]byte
	checkIO(t, asyncIO(peer.Read, buf[:1]), 1, nil)
	checkIO(t, first, 1, nil)
	checkIO(t, asyncIO(peer.Read, buf[1:]), 1, nil)
	checkIO(t, next, 1, nil)
	if l.state != reservedForWaiter {
		t.Fatalf("writer woke with state %d, want a reserved turn", l.state)
	}
	if string(buf[:]) != "ab" {
		t.Fatalf("got %q after handoff", buf)
	}
}

func TestConcurrentDeadlines(t *testing.T) {
	c, peer := deadlinePair(t)
	// Close the peer so a missed wake-up can't hang the test.
	timer := time.AfterFunc(5*time.Second, func() { peer.Close() })
	defer timer.Stop()
	const workers = 4
	var written [workers]int
	var read [workers][workers]int
	var writers, readers sync.WaitGroup
	for i := 0; i < workers; i++ {
		writers.Add(1)
		go func(id int) {
			defer writers.Done()
			rng := rand.New(rand.NewSource(int64(id)))
			var data [127]byte
			for j := range data {
				data[j] = byte(id)
			}
			for sent := 0; sent < 32; {
				size := 1 + rng.Intn(len(data))
				n, err := c.Write(data[:size])
				written[id] += n // Include partial writes that timed out.
				if errors.Is(err, os.ErrDeadlineExceeded) {
					runtime.Gosched()
					continue
				}
				if err != nil || n != size {
					t.Errorf("Write(%d) = (%d, %v)", size, n, err)
					return
				}
				sent++
			}
		}(i)
	}
	waitSleepers(t, &c.w.r.pipe.turn, workers-1)
	for i := 0; i < workers; i++ {
		readers.Add(1)
		go func(id int) {
			defer readers.Done()
			var buf [17]byte
			for {
				n, err := peer.Read(buf[:])
				for _, tag := range buf[:n] {
					if tag >= workers {
						t.Errorf("unexpected byte %d", tag)
						return
					}
					read[id][tag]++
				}
				if err == io.EOF {
					return
				}
				if errors.Is(err, os.ErrDeadlineExceeded) {
					runtime.Gosched()
				} else if err != nil {
					t.Error(err)
					return
				}
			}
		}(i)
	}
	rng := rand.New(rand.NewSource(1))
	set := []func(time.Time) error{c.SetWriteDeadline, peer.SetReadDeadline}
	for i := 0; i < 96; i++ {
		var d time.Time
		if rng.Intn(3) != 0 {
			d = time.Now().Add(time.Duration(rng.Intn(61)-20) * time.Microsecond)
		}
		if err := set[rng.Intn(len(set))](d); err != nil {
			t.Fatal(err)
		}
		runtime.Gosched()
	}
	for _, reset := range set {
		if err := reset(time.Time{}); err != nil {
			t.Fatal(err)
		}
	}
	writers.Wait()
	c.Close()
	readers.Wait()
	var received [workers]int
	for _, counts := range read {
		for tag, n := range counts {
			received[tag] += n
		}
	}
	if received != written {
		t.Fatalf("received %v bytes per writer, want %v", received, written)
	}
}

func TestWriteGenerationWrap(t *testing.T) {
	c, peer := deadlinePair(t)
	old := c.w.r.pipe.currentWrite()
	c.w.r.pipe.generation = ^uint32(0)
	w := asyncIO(c.Write, nil)
	checkIO(t, asyncIO(peer.Read, nil), 0, nil)
	checkIO(t, w, 0, nil)
	if c.w.r.pipe.currentWrite() == old {
		t.Fatal("reused a pendingWrite after generation wrap")
	}
}
