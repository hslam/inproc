// Copyright (c) 2026 Meng Huang (mhboy@outlook.com)
// This package is licensed under a MIT license that can be found in the LICENSE file.

package inproc

import (
	"io"
	"math/bits"
	"net"
	"os"
	"sync/atomic"
	"time"
	"unsafe"
)

// readSide and writeSide identify the two ends of a pipe.
// closedRead and closedWrite reuse those bits to record which ends
// have closed.
// On an established connection, conn.Close closes the read end of one
// pipe and the write end of the other.
// setDeadline takes readSide or writeSide as its side argument to
// choose the read or write deadline.
// A timeout closes neither end.
const (
	readSide  uint32 = 1
	writeSide uint32 = 2

	closedRead  = readSide
	closedWrite = writeSide
)

// A pendingWrite tracks the buffer and copy progress for one write chunk.
// The pipe reuses it across writes until the generation counter wraps.
// The low 32 bits of state hold the remaining bytes plus one, or zero
// when idle, after the last reservation, or after cancellation.
// The extra unit lets a reader acknowledge even a zero-length Write.
// The high 32 bits identify the write to prevent a stale reservation.
type pendingWrite struct {
	state  uint64
	copied uint64
	epoch  uint64 // Value of p.wd.epoch() at the start of Write.
	buf    []byte
}

// publish makes the buffer available to readers by storing state last.
func (w *pendingWrite) publish(b []byte, generation uint32, epoch uint64) {
	w.buf = b
	atomic.StoreUint64(&w.copied, 0)
	atomic.StoreUint64(&w.epoch, epoch)
	atomic.StoreUint64(&w.state, uint64(generation)<<32|(uint64(len(b))+1))
}

// reserve claims up to size bytes. left is the number of bytes remaining
// before the claim. If state changed, ok is false and the caller must retry.
func (w *pendingWrite) reserve(state uint64, size int) (left, n int, ok bool) {
	left = int(uint32(state) - 1)
	n = size
	if n > left {
		n = left
	}
	next := state - uint64(n)
	if n == left {
		next = 0
	}
	return left, n, atomic.CompareAndSwapUint64(&w.state, state, next)
}

// consume copies the reserved bytes and reports whether the writer should
// recheck its copy count. Other readers may still be copying.
func (w *pendingWrite) consume(b []byte, left int) bool {
	credit := uint64(len(b))
	if len(b) == left {
		credit++
	}
	if credit == 0 {
		return false
	}
	// Read w.buf only after reserve succeeds. The writer cannot clear w.buf
	// or return from Write until w.copied includes this reservation.
	data := w.buf
	copy(b, data[len(data)-left:])
	atomic.AddUint64(&w.copied, credit)
	return atomic.LoadUint64(&w.state) == 0
}

// revoke cancels unclaimed bytes and reports how many bytes readers reserved.
// If readers already claimed the whole chunk, revoke returns (0, false)
// and the chunk completes normally once they finish copying it.
func (w *pendingWrite) revoke(total uint64) (uint64, bool) {
	state := atomic.SwapUint64(&w.state, 0)
	if state == 0 {
		return 0, false
	}
	return total - uint64(uint32(state)), true
}

const (
	writerIdle   = 0
	writerActive = 1
	// When busy is reservedForWaiter, any writer waking from turn can claim
	// the writer slot. New writers must wait.
	reservedForWaiter = 2
)

// Allow a short burst of consecutive writes. A running writer can otherwise
// keep reacquiring the writer slot indefinitely, especially with GOMAXPROCS=1.
const writeBurst = 64

// A pipe carries data one way. It allows one active writer at a time
// and any number of concurrent readers.
type pipe struct {
	// Keep initial first for 64-bit atomic alignment on 32-bit platforms.
	initial    pendingWrite
	current    unsafe.Pointer
	generation uint32

	busy uint32 // writerIdle, writerActive, or reservedForWaiter

	flags uint32 // closedRead and closedWrite

	// Hints for the early writer wake in read. The writer updates them only
	// when no reader holds a reservation, so a reader with one can read them.
	// A size class is bits.Len32(size). Sizes 4-7 are class 3 and 8-15 are class 4.
	minSkipClass   uint8 // During backoff, this class and larger never wake the writer early, while smaller ones may.
	skipEarlyWakes uint8 // Remaining skips. Zero allows retrying early writer wakes and updating minSkipClass.
	wakeBackoff    uint8 // Controls the skip count for the next backoff. Only changes when skipEarlyWakes is zero.

	readers sleeper // Readers waiting for a write.
	done    sleeper // The active writer waiting for readers to finish copying.
	turn    sleeper // Other writers waiting for the writer slot.

	rd, wd deadline

	closeErr error
}

func (p *pipe) init() {
	p.readers.init()
	p.done.init()
	p.turn.init()
	p.current = unsafe.Pointer(&p.initial)
}

// currentWrite returns the pendingWrite shared by the writer and readers.
// It remains available when the pipe is idle.
func (p *pipe) currentWrite() *pendingWrite { return (*pendingWrite)(atomic.LoadPointer(&p.current)) }

// replacePendingWrite installs a new pendingWrite after wraparound
// and restarts the generation at 1.
// A stalled CAS on the old pendingWrite cannot match a later write.
func (p *pipe) replacePendingWrite() *pendingWrite {
	w := new(pendingWrite)
	atomic.StorePointer(&p.current, unsafe.Pointer(w))
	p.generation = 1
	return w
}

// readErr and writeErr use the flags observed by the caller when I/O
// must stop. Zero flags mean the caller detected a timeout.
// A closed end always returns io.ErrClosedPipe, even when both ends close.
// If only the other end is closed, reads and writes return closeErr if set,
// otherwise io.EOF for reads and io.ErrClosedPipe for writes.
func (p *pipe) readErr(flags uint32) error {
	if flags&closedRead != 0 {
		return io.ErrClosedPipe
	}
	if flags != 0 {
		if p.closeErr != nil {
			return p.closeErr
		}
		return io.EOF
	}
	return os.ErrDeadlineExceeded
}

func (p *pipe) writeErr(flags uint32) error {
	if flags == closedRead && p.closeErr != nil {
		return p.closeErr
	}
	if flags != 0 {
		return io.ErrClosedPipe
	}
	return os.ErrDeadlineExceeded
}

func (p *pipe) read(b []byte) (int, error) {
	epoch := p.rd.epoch()
	for {
		// Load w and w.state before checking deadlines so reserve can
		// claim only the write this reader saw before the check.
		w := p.currentWrite()
		state := atomic.LoadUint64(&w.state)
		if flags := atomic.LoadUint32(&p.flags); flags != 0 || p.rd.exceeded(epoch) {
			return 0, p.readErr(flags)
		}
		// Wait for a new write if none is pending or the pending write
		// timed out. The writer may not have revoked it yet.
		if state == 0 || p.wd.exceeded(atomic.LoadUint64(&w.epoch)) {
			readers := &p.readers
			readers.enter()
			// A write, close, or timeout may have occurred before this
			// reader registered in enter. Recheck all three before waiting.
			for p.shouldWaitForWrite(epoch) {
				readers.c.Wait()
				// If readers.wakePending is 0, break and recheck in the outer loop.
				// Otherwise clear it, then recheck in shouldWaitForWrite in case
				// another reader already took the bytes.
				if atomic.LoadUint32(&readers.wakePending) == 0 {
					break
				}
				atomic.StoreUint32(&readers.wakePending, 0)
			}
			readers.leave()
			continue
		}
		left, n, ok := w.reserve(state, len(b))
		if !ok {
			continue
		}
		// Signal the writer before copying so its wake-up overlaps with the copy.
		// Check n > 0 first because Read(nil) on a non-empty write reserves nothing.
		// Without a reservation, reading w.buf or the hints could race with the writer.
		// Wake only for a whole nonempty chunk when no other reader or writer is queued.
		// During backoff, wake only below minSkipClass so equal and larger classes skip.
		if n > 0 && atomic.LoadInt32(&p.readers.n) == 0 &&
			atomic.LoadInt32(&p.turn.n) == 0 && n == len(w.buf) &&
			(p.skipEarlyWakes == 0 || uint8(bits.Len32(uint32(n))) < p.minSkipClass) {
			p.done.ensureWake()
		}
		// Wake the writer when no bytes remain to reserve, whether readers reserved
		// or the writer revoked them, unless a wake signal is already pending.
		// A pending signal suffices because consume adds to w.copied before this load,
		// and the writer clears wakePending before it rechecks w.copied.
		if w.consume(b[:n], left) && atomic.LoadUint32(&p.done.wakePending) == 0 {
			p.done.wakeOne()
		}
		if n < left {
			// This read took only part of the write, but another reader
			// may already have taken the rest. Ask a waiting reader to recheck.
			p.readers.ensureWake()
		}
		return n, nil
	}
}

func (p *pipe) write(b []byte) (int, error) {
	epoch := p.wd.epoch()
	if flags := atomic.LoadUint32(&p.flags); flags != 0 || p.wd.exceeded(epoch) {
		return 0, p.writeErr(flags)
	}
	if !atomic.CompareAndSwapUint32(&p.busy, writerIdle, writerActive) {
		if err := p.acquireWriter(epoch); err != nil {
			return 0, err
		}
	}
	// The low 32 bits of state need room for the chunk size plus one.
	// Hold the writer slot across chunks so other writes cannot interleave.
	const maxChunk = 1<<31 - 1
	n := 0
	for {
		size := len(b) - n
		if size > maxChunk {
			size = maxChunk
		}

		w := p.currentWrite()
		p.generation++
		if p.generation == 0 {
			w = p.replacePendingWrite()
		}
		w.publish(b[n:n+size], p.generation, epoch)
		p.readers.wakeOne()

		k, err := p.awaitCopied(w, size, epoch)
		w.buf = nil
		n += k
		if err != nil || n == len(b) {
			p.releaseWriter()
			return n, err
		}
	}
}

// shouldWaitForWrite runs between enter and Wait. It returns false if the
// pipe closed, the read timed out, or a usable write is pending.
// A zero-length Write is usable. A timed-out Write is not.
func (p *pipe) shouldWaitForWrite(epoch uint64) bool {
	if atomic.LoadUint32(&p.flags) != 0 || p.rd.exceeded(epoch) {
		return false
	}
	w := p.currentWrite()
	return atomic.LoadUint64(&w.state) == 0 || p.wd.exceeded(atomic.LoadUint64(&w.epoch))
}

// awaitCopied waits for readers to copy one chunk. On close or write timeout,
// it revokes any unclaimed bytes, waits for copies already in progress,
// and returns the copied byte count with an error. If readers had already
// claimed the whole chunk, it waits for them and returns size, nil.
func (p *pipe) awaitCopied(w *pendingWrite, size int, epoch uint64) (int, error) {
	// The last reservation adds one to acknowledge even a zero-length Write.
	total := uint64(size) + 1
	if atomic.LoadUint64(&w.copied) == total {
		return size, nil
	}
	s := &p.done
	// waits tracks writer waits after an early signal from read.
	// 0 means no early signal was seen, 1 means the writer did not wait again,
	// and higher means the writer waited again after seeing one.
	var waits int
	s.enter()
	for atomic.LoadUint64(&w.copied) != total {
		if flags := atomic.LoadUint32(&p.flags); flags != 0 || p.wd.exceeded(epoch) {
			if reserved, ok := w.revoke(total); ok {
				// Wait only for the copies readers already reserved.
				for atomic.LoadUint64(&w.copied) != reserved {
					s.c.Wait()
					atomic.StoreUint32(&s.wakePending, 0)
				}
				s.leave()
				return int(reserved), p.writeErr(flags)
			}
		}
		s.c.Wait()
		if atomic.LoadUint32(&s.wakePending) != 0 {
			waits = 1
			atomic.StoreUint32(&s.wakePending, 0)
		} else if waits != 0 {
			waits++
		}
	}
	s.leave()
	if waits > 1 || p.wakeBackoff != 0 {
		p.updateWakeBackoff(size, waits)
	}
	return size, nil
}

// updateWakeBackoff tunes early wakes after a chunk is fully copied.
// It ignores empty writes and uses waits after an early signal as a hint,
// since other wake-ups can still cause extra waits.
// The cutoff and backoff level only change once no skips remain.
func (p *pipe) updateWakeBackoff(size, waits int) {
	if size == 0 {
		// Ignore empty writes. Readers never wake the writer early for them,
		// so there is nothing to tune.
		return
	}
	class := uint8(bits.Len32(uint32(size)))
	if p.skipEarlyWakes != 0 {
		// Keep the cutoff fixed while skips remain.
		// Readers may still wake the writer early for smaller classes,
		// and for any class once skips run out.
		if class >= p.minSkipClass || waits > 1 {
			// Consume one skip if the write is at or above the cutoff,
			// or if the writer waited again. Otherwise leave skipEarlyWakes unchanged.
			p.skipEarlyWakes--
		}
	} else if waits > 1 {
		// Waiting again after an early signal suggests the writer woke too soon.
		if p.minSkipClass != 0 && class > p.minSkipClass {
			// A larger write tells us little about smaller classes, so keep the
			// cutoff and level. Vary skips by 0 or 1 so retries do not always
			// hit the same write in a repeating cycle.
			p.skipEarlyWakes = p.wakeBackoff + uint8(bits.OnesCount32(p.generation*p.generation)&1)
			return
		}
		if class != p.minSkipClass {
			// Move the cutoff down, or set it first, so backoff covers this class and larger.
			// Restart wakeBackoff so the new cutoff starts with a short skip count.
			p.minSkipClass = class
			p.wakeBackoff = 0
		}
		if p.wakeBackoff < 127 {
			// Increase wakeBackoff to retry early wakes less often.
			// Below 127 it grows (126 becomes 254).
			// At 127 or more it stays unchanged to avoid uint8 overflow.
			p.wakeBackoff = 2*p.wakeBackoff + 2
		}
		p.skipEarlyWakes = p.wakeBackoff
	} else if waits == 1 && class == p.minSkipClass && p.wakeBackoff != 0 {
		// The writer saw an early signal at the cutoff class and did not
		// wait again. Only this class shows early wakes work here again,
		// so step the level down to retry sooner.
		p.wakeBackoff >>= 1
		if p.wakeBackoff == 0 {
			// Raise the cutoff one class and reset wakeBackoff to 2 without starting skips yet.
			p.minSkipClass++
			p.wakeBackoff = 2
		}
	}
}

// acquireWriter waits for the previous Write without holding a mutex over I/O.
// A woken writer can claim a reserved turn before new writers can barge in.
func (p *pipe) acquireWriter(epoch uint64) error {
	g := &p.turn
	g.enter()
	for {
		var err error
		if flags := atomic.LoadUint32(&p.flags); flags != 0 {
			err = p.writeErr(flags)
		} else if p.wd.exceeded(epoch) {
			err = os.ErrDeadlineExceeded
		}
		if err != nil {
			// This writer may have taken a wake-up meant for a later writer,
			// for example after a deadline expired and was reset. If the
			// writer slot is idle, pass the wake-up on.
			if atomic.LoadUint32(&p.busy) == writerIdle {
				g.c.Signal()
			}
			g.leave()
			return err
		}
		if atomic.CompareAndSwapUint32(&p.busy, writerIdle, writerActive) {
			break
		}
		g.c.Wait()
		atomic.StoreUint32(&g.wakePending, 0)
		if atomic.CompareAndSwapUint32(&p.busy, reservedForWaiter, writerActive) {
			break
		}
	}
	g.leave()
	return nil
}

func (p *pipe) releaseWriter() {
	g := &p.turn
	if p.generation%writeBurst == 0 && atomic.LoadInt32(&g.n) != 0 {
		g.mu.Lock()
		if atomic.LoadInt32(&g.n) != 0 {
			atomic.StoreUint32(&p.busy, reservedForWaiter)
			g.c.Signal()
			g.mu.Unlock()
			return
		}
		g.mu.Unlock()
	}
	atomic.StoreUint32(&p.busy, writerIdle)
	// Avoid signaling again until a woken writer has had a chance to run.
	g.ensureWake()
}

// deadlineFor pairs each deadline with the waiters to wake on timeout or close.
func (p *pipe) deadlineFor(side uint32) (*deadline, deadlineWaiters) {
	if side == writeSide {
		return &p.wd, deadlineWaiters{queue: &p.turn, activeWriter: &p.done}
	}
	return &p.rd, deadlineWaiters{queue: &p.readers}
}

func (p *pipe) setDeadline(t time.Time, side uint32) error {
	d, waiters := p.deadlineFor(side)
	d.mu.Lock()
	if flags := atomic.LoadUint32(&p.flags); flags != 0 {
		d.mu.Unlock()
		if flags&side != 0 {
			return net.ErrClosed
		}
		// Only the other end has closed. I/O on this end already returns
		// a close error, so leave the deadline unchanged.
		return nil
	}
	wake := d.set(t, waiters)
	d.mu.Unlock()
	if wake {
		waiters.wake()
	}
	return nil
}

// close serializes closers on p.rd.mu so only the first close sets p.closeErr.
// p.closeErr is written before the atomic store to p.flags and never changes,
// so callers that observe nonzero flags can read it without a lock.
// Stopping the write timer under p.wd.mu after storing p.flags ensures a
// concurrent setDeadline either sees the close or has its timer stopped here.
func (p *pipe) close(side uint32, err error) {
	if atomic.LoadUint32(&p.flags)&side != 0 {
		return
	}

	rd, readers := p.deadlineFor(readSide)
	rd.mu.Lock()
	flags := atomic.LoadUint32(&p.flags)
	if flags&side != 0 {
		rd.mu.Unlock()
		return
	}
	if flags == 0 && err != nil {
		p.closeErr = err
	}
	atomic.StoreUint32(&p.flags, flags|side)
	rd.stopTimer()
	rd.mu.Unlock()
	readers.wake()

	wd, writers := p.deadlineFor(writeSide)
	wd.mu.Lock()
	wd.stopTimer()
	wd.mu.Unlock()
	writers.wake()
}
