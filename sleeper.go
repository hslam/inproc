// Copyright (c) 2026 Meng Huang (mhboy@outlook.com)
// This package is licensed under a MIT license that can be found in the LICENSE file.

package inproc

import (
	"sync"
	"sync/atomic"
)

// sleeper tracks waiters on a condition variable.
// enter locks mu and increments n. leave decrements n and unlocks mu.
// c.Wait releases mu while blocked.
// n counts goroutines between enter and leave.
// A goroutine may have incremented n without calling Wait yet.
type sleeper struct {
	n           int32
	mu          sync.Mutex
	wakePending uint32
	c           sync.Cond
}

func (s *sleeper) init() { s.c.L = &s.mu }

func (s *sleeper) enter() {
	s.mu.Lock()
	atomic.StoreInt32(&s.n, s.n+1)
}

func (s *sleeper) leave() {
	atomic.StoreInt32(&s.n, s.n-1)
	s.mu.Unlock()
}

func (s *sleeper) wakeOne() {
	if atomic.LoadInt32(&s.n) != 0 {
		// Wait registers the waiter before releasing mu.
		// Taking mu prevents a lost signal between the
		// condition check and Wait.
		s.mu.Lock()
		s.mu.Unlock()
		s.c.Signal()
	}
}

func (s *sleeper) wakeAll() {
	if atomic.LoadInt32(&s.n) != 0 {
		// Prevent a missed broadcast for the same reason as wakeOne.
		s.mu.Lock()
		s.mu.Unlock()
		s.c.Broadcast()
	}
}

// ensureWake signals one waiter when waiters exist and wakePending is 0,
// avoiding duplicate signals while one is pending. Any waiter returning from
// Wait may clear wakePending, so every waiter must recheck its condition.
func (s *sleeper) ensureWake() {
	if atomic.LoadInt32(&s.n) != 0 && atomic.LoadUint32(&s.wakePending) == 0 {
		s.signal()
	}
}

func (s *sleeper) signal() {
	s.mu.Lock()
	if atomic.LoadInt32(&s.n) != 0 && atomic.LoadUint32(&s.wakePending) == 0 {
		atomic.StoreUint32(&s.wakePending, 1)
		s.c.Signal()
	}
	s.mu.Unlock()
}
