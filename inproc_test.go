// Copyright (c) 2021 Meng Huang (mhboy@outlook.com)
// This package is licensed under a MIT license that can be found in the LICENSE file.

package inproc

import (
	"errors"
	"net"
	"runtime"
	"sync"
	"testing"
	"time"
)

func TestINPROC(t *testing.T) {
	address := ":9999"
	if _, err := Dial(address); err == nil {
		t.Error(err)
	}
	l, err := Listen(address)
	if err != nil {
		t.Error(err)
	}
	if _, err := Listen(address); err == nil {
		t.Error()
	}
	wg := sync.WaitGroup{}
	wg.Add(1)
	go func() {
		defer wg.Done()
		for {
			conn, err := l.Accept()
			if err != nil {
				return
			}
			wg.Add(1)
			go func(conn net.Conn) {
				defer wg.Done()
				buf := make([]byte, 1024)
				for {
					n, err := conn.Read(buf)
					if err != nil {
						break
					}
					conn.Write(buf[:n])
				}
				conn.Close()
			}(conn)
		}
	}()
	conn, err := Dial(address)
	if err != nil {
		t.Error(err)
	}
	conn.SetWriteDeadline(time.Now().Add(time.Second))
	conn.SetReadDeadline(time.Now().Add(time.Second))
	conn.SetDeadline(time.Now().Add(time.Second))
	conn.LocalAddr()
	raddr := conn.RemoteAddr()
	raddr.Network()
	raddr.String()

	str := "Hello World"
	conn.Write([]byte(str))
	buf := make([]byte, 1024)
	n, err := conn.Read(buf)
	if err != nil {
		t.Error(err)
	}
	if string(buf[:n]) != str {
		t.Errorf("error %s != %s", string(buf[:n]), str)
	}
	time.Sleep(time.Millisecond)
	conn.Close()
	l.Addr()
	l.Close()
	wg.Wait()
}

// waitLocker signals when Cond.Wait has registered the waiting Dial.
type waitLocker struct {
	sync.Locker
	waiting chan struct{}
}

func (l *waitLocker) Unlock() {
	if l.waiting != nil {
		close(l.waiting)
		l.waiting = nil
	}
	l.Locker.Unlock()
}

func dialAsync(address string) <-chan error {
	result := make(chan error, 1)
	go func() {
		c, err := Dial(address)
		if c != nil {
			c.Close()
		}
		result <- err
	}()
	return result
}

func waitResult(t *testing.T, result <-chan error) error {
	t.Helper()
	timer := time.NewTimer(5 * time.Second)
	defer timer.Stop()
	select {
	case err := <-result:
		return err
	case <-timer.C:
		t.Fatal("operation still blocked after Close")
		return nil
	}
}

func TestCloseWhileDialing(t *testing.T) {
	ln, err := Listen(t.Name())
	if err != nil {
		t.Fatal(err)
	}
	l := ln.(*listener)
	waiting := make(chan struct{})
	l.cond.L = &waitLocker{&l.locker, waiting}
	result := dialAsync(t.Name())
	select {
	case <-waiting:
		l.Close()
	case err := <-result:
		t.Fatalf("Dial returned before Close: %v", err)
	case <-time.After(5 * time.Second):
		t.Fatal("Dial did not enter Cond.Wait")
	}
	if err := waitResult(t, result); !errors.Is(err, net.ErrClosed) {
		t.Fatalf("Dial returned %v, want net.ErrClosed", err)
	}
}

func TestAcceptAfterClose(t *testing.T) {
	ln, err := Listen(t.Name())
	if err != nil {
		t.Fatal(err)
	}
	l := ln.(*listener)
	l.Close()
	for i := 0; i < 2; i++ {
		if _, err := l.Accept(); !errors.Is(err, net.ErrClosed) {
			t.Errorf("Accept returned %v, want net.ErrClosed", err)
		}
	}
	if n := len(l.accepters); n != 0 {
		t.Fatalf("%d pending accepts after Close", n)
	}
}

func TestCloseAfterRebind(t *testing.T) {
	old, err := Listen(t.Name())
	if err != nil {
		t.Fatal(err)
	}
	old.Close()
	l, err := Listen(t.Name())
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	old.Close()
	if other, err := Listen(t.Name()); err == nil {
		other.Close()
		t.Fatal("closing the old listener unregistered the new one")
	}
}

func TestCloseDuringConnect(t *testing.T) {
	for i := 0; i < 100; i++ {
		l, err := Listen(t.Name())
		if err != nil {
			t.Fatal(err)
		}
		accepted := make(chan error, 1)
		go func() {
			c, err := l.Accept()
			if c != nil {
				c.Close()
			}
			accepted <- err
		}()
		dialed := dialAsync(t.Name())
		runtime.Gosched()
		l.Close()
		acceptErr := waitResult(t, accepted)
		dialErr := waitResult(t, dialed)
		if (acceptErr == nil) != (dialErr == nil) {
			t.Fatalf("Accept returned %v, Dial returned %v", acceptErr, dialErr)
		}
	}
}
