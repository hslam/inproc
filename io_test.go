// Copyright (c) 2026 Meng Huang (mhboy@outlook.com)
// This package is licensed under a MIT license that can be found in the LICENSE file.

package inproc

import (
	"io"
	"net"
	"os"
	"strings"
	"testing"
	"time"
)

func TestPipe(t *testing.T) {
	r, w := Pipe()
	defer r.Close()
	data := strings.Repeat("hello", 1024)
	done := make(chan error, 1)
	go func() {
		_, err := io.Copy(w, strings.NewReader(data))
		w.Close()
		done <- err
	}()
	b, err := io.ReadAll(r)
	if err != nil {
		t.Fatal(err)
	}
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	if string(b) != data {
		t.Fatalf("read %q, want %q", b, data)
	}
}

func TestPipeDeadline(t *testing.T) {
	r, w := Pipe()
	defer r.Close()
	defer w.Close()

	buf := make([]byte, 1)
	read := asyncIO(r.Read, buf)
	waitSleepers(t, &r.pipe.readers, 1)
	if err := r.SetReadDeadline(time.Now()); err != nil {
		t.Fatal(err)
	}
	checkIO(t, read, 0, os.ErrDeadlineExceeded)
	checkIO(t, asyncIO(r.Read, buf), 0, os.ErrDeadlineExceeded)
	if err := r.SetReadDeadline(time.Time{}); err != nil {
		t.Fatal(err)
	}

	write := asyncIO(w.Write, []byte("ab"))
	checkIO(t, asyncIO(r.Read, buf), 1, nil)
	if buf[0] != 'a' {
		t.Fatalf("read %q before timeout", buf)
	}
	if err := w.SetWriteDeadline(time.Now()); err != nil {
		t.Fatal(err)
	}
	checkIO(t, write, 1, os.ErrDeadlineExceeded)
	checkIO(t, asyncIO(w.Write, []byte("x")), 0, os.ErrDeadlineExceeded)
	if err := w.SetWriteDeadline(time.Time{}); err != nil {
		t.Fatal(err)
	}

	write = asyncIO(w.Write, []byte("c"))
	checkIO(t, asyncIO(r.Read, buf), 1, nil)
	checkIO(t, write, 1, nil)
	if buf[0] != 'c' {
		t.Fatalf("read %q after clearing deadline", buf)
	}
}

func TestPipeClose(t *testing.T) {
	r, w := Pipe()
	read := asyncIO(r.Read, make([]byte, 1))
	waitSleepers(t, &r.pipe.readers, 1)
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	checkIO(t, read, 0, io.EOF)
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	checkIO(t, asyncIO(w.Write, nil), 0, io.ErrClosedPipe)
	if err := w.SetWriteDeadline(time.Now()); err != net.ErrClosed {
		t.Fatalf("SetWriteDeadline after Close returned %v", err)
	}
	if err := r.SetReadDeadline(time.Now()); err != nil {
		t.Fatal(err)
	}
	r.Close()

	r, w = Pipe()
	write := asyncIO(w.Write, []byte("xy"))
	checkIO(t, asyncIO(r.Read, make([]byte, 1)), 1, nil)
	waitSleepers(t, &w.r.pipe.done, 1)
	if err := r.Close(); err != nil {
		t.Fatal(err)
	}
	checkIO(t, write, 1, io.ErrClosedPipe)
	if err := r.Close(); err != nil {
		t.Fatal(err)
	}
	checkIO(t, asyncIO(r.Read, nil), 0, io.ErrClosedPipe)
	if err := r.SetReadDeadline(time.Now()); err != net.ErrClosed {
		t.Fatalf("SetReadDeadline after Close returned %v", err)
	}
	if err := w.SetWriteDeadline(time.Now()); err != nil {
		t.Fatal(err)
	}
	w.Close()
}
