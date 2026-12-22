// Copyright (c) 2026 Meng Huang (mhboy@outlook.com)
// This package is licensed under a MIT license that can be found in the LICENSE file.

package inproc

import (
	"sync"
	"sync/atomic"
	"time"
	"unsafe"
)

// Changing a live deadline affects pending I/O. After expiry, advancing
// the epoch makes old operations time out even if the deadline is cleared
// before a waiter runs. A nil snapshot means no deadline was ever set.
type snapshot struct {
	epoch uint64
	at    time.Time
}

// clearedDeadline is a shared, immutable snapshot for a cleared deadline at epoch 0.
// Reusing it avoids an allocation. A nonzero epoch still needs its own snapshot.
var clearedDeadline snapshot

func (v *snapshot) expired() bool { return v != nil && !v.at.IsZero() && time.Until(v.at) <= 0 }

// deadlineWaiters groups the waiters for one deadline. A close or timeout
// wakes them, as does a deadline change if the old or new time has passed.
// For reads, queue holds the readers and activeWriter is nil.
// For writes, activeWriter waits for readers to finish copying,
// and queue holds the writers waiting for their turn.
type deadlineWaiters struct {
	queue        *sleeper
	activeWriter *sleeper
}

func (w deadlineWaiters) wake() {
	if w.activeWriter != nil {
		w.activeWriter.wakeOne()
	}
	w.queue.wakeAll()
}

type deadline struct {
	ptr   unsafe.Pointer
	mu    sync.Mutex
	timer *time.Timer
}

func (d *deadline) load() *snapshot { return (*snapshot)(atomic.LoadPointer(&d.ptr)) }

func (d *deadline) store(v *snapshot) { atomic.StorePointer(&d.ptr, unsafe.Pointer(v)) }

// replace publishes a snapshot and reports whether the old deadline
// had expired. If so, it advances the epoch so pending operations time out.
// Published snapshots may be shared and are never modified.
// The caller holds d.mu.
func (d *deadline) replace(t time.Time) (*snapshot, bool) {
	old := d.load()
	var oldExpired bool
	if !t.IsZero() {
		// Rebuild t from time.Now so it carries a monotonic reading. Then a system
		// clock change cannot make expired() disagree with the timer.
		now := time.Now()
		t = now.Add(t.Sub(now))
		// Same check as old.expired(), reusing now.
		oldExpired = old != nil && !old.at.IsZero() && !now.Before(old.at)
	} else {
		oldExpired = old.expired()
	}
	var epoch uint64
	if old != nil {
		epoch = old.epoch
	}
	if oldExpired {
		epoch++
	}
	next := &clearedDeadline
	if !t.IsZero() || epoch != 0 {
		next = &snapshot{epoch: epoch, at: t}
	}
	d.store(next)
	return next, oldExpired
}

// set updates the deadline and its timer. The caller holds d.mu.
// It reports whether to wake waiters after unlocking. The timer is created
// on the first future deadline and keeps the waiters passed in that call.
func (d *deadline) set(t time.Time, waiters deadlineWaiters) bool {
	if t.IsZero() {
		if old := d.load(); old == nil || old.at.IsZero() {
			// No deadline is set. No timer is running, the epoch does not
			// change, and no waiter needs waking.
			return false
		}
		_, oldExpired := d.replace(t)
		d.stopTimer()
		return oldExpired
	}
	next, oldExpired := d.replace(t)
	remaining := time.Until(next.at)
	newExpired := remaining <= 0
	if newExpired {
		d.stopTimer()
	} else if d.timer == nil {
		d.timer = time.AfterFunc(remaining, waiters.wake)
	} else {
		d.timer.Reset(remaining)
	}
	// If the old deadline expired, waiters must see the epoch change.
	// If the new deadline has already expired, no timer will wake them.
	return oldExpired || newExpired
}

func (d *deadline) stopTimer() {
	if d.timer != nil {
		d.timer.Stop()
	}
}

func (d *deadline) epoch() uint64 {
	if v := d.load(); v != nil {
		return v.epoch
	}
	return 0
}

// exceeded reports whether the deadline was exceeded for an operation that
// began at epoch. This includes a deadline that expired and was then reset or
// cleared. A deadline that was never set is never exceeded.
//
// The nil check stays here so that the common case remains small enough to
// inline. exceededAt handles the rest.
func (d *deadline) exceeded(epoch uint64) bool {
	v := d.load()
	return v != nil && d.exceededAt(v, epoch)
}

func (d *deadline) exceededAt(v *snapshot, epoch uint64) bool {
	if epoch != v.epoch {
		return true
	}
	if !v.expired() {
		return false
	}
	// A setter may have sampled a live deadline but not yet published
	// its replacement. Recheck under d.mu so a deadline that was just
	// extended isn't treated as exceeded. Otherwise a reader could wait
	// for another write even though one is already pending.
	// Callers may hold a sleeper lock. To avoid reversing the lock order,
	// setDeadline and close must release d.mu before waking waiters.
	d.mu.Lock()
	v = d.load()
	exceeded := epoch != v.epoch || v.expired()
	d.mu.Unlock()
	return exceeded
}
