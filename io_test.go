// Copyright (c) 2026 Meng Huang (mhboy@outlook.com)
// This package is licensed under a MIT license that can be found in the LICENSE file.

package inproc

import (
	"errors"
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

func TestPipePartialReads(t *testing.T) {
	r, w := Pipe()
	defer r.Close()
	defer w.Close()

	const data = "abcd"
	var buf [len(data)]byte
	var reads [len(data)]<-chan ioResult
	for i := range reads {
		reads[i] = asyncIO(r.Read, buf[i:i+1])
	}
	waitSleepers(t, &r.pipe.readers, int32(len(reads)))
	write := asyncIO(w.Write, []byte(data))
	for _, read := range reads {
		checkIO(t, read, 1, nil)
	}
	checkIO(t, write, len(data), nil)
	for i := range data {
		if strings.IndexByte(string(buf[:]), data[i]) < 0 {
			t.Fatalf("missing %q in %q", data[i], buf[:])
		}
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

func TestPipeWriterCloseWithError(t *testing.T) {
	r, w := Pipe()
	cause := errors.New("write failed")
	read := asyncIO(r.Read, make([]byte, 1))
	waitSleepers(t, &r.pipe.readers, 1)
	if err := w.CloseWithError(cause); err != nil {
		t.Fatal(err)
	}
	checkIO(t, read, 0, cause)
	if err := w.CloseWithError(errors.New("second close")); err != nil {
		t.Fatal(err)
	}
	w.Close()
	checkIO(t, asyncIO(r.Read, nil), 0, cause)
	checkIO(t, asyncIO(w.Write, nil), 0, io.ErrClosedPipe)
	if err := r.CloseWithError(errors.New("read failed")); err != nil {
		t.Fatal(err)
	}
	checkIO(t, asyncIO(r.Read, nil), 0, io.ErrClosedPipe)
	checkIO(t, asyncIO(w.Write, nil), 0, io.ErrClosedPipe)
}

func TestPipeReaderCloseWithError(t *testing.T) {
	r, w := Pipe()
	cause := errors.New("read failed")
	write := asyncIO(w.Write, []byte("ab"))
	checkIO(t, asyncIO(r.Read, make([]byte, 1)), 1, nil)
	waitSleepers(t, &r.pipe.done, 1)
	queued := asyncIO(w.Write, []byte("c"))
	waitSleepers(t, &r.pipe.turn, 1)
	if err := r.CloseWithError(cause); err != nil {
		t.Fatal(err)
	}
	checkIO(t, write, 1, cause)
	checkIO(t, queued, 0, cause)
	if err := r.CloseWithError(errors.New("second close")); err != nil {
		t.Fatal(err)
	}
	r.Close()
	checkIO(t, asyncIO(w.Write, nil), 0, cause)
	checkIO(t, asyncIO(r.Read, nil), 0, io.ErrClosedPipe)
	w.Close()
	checkIO(t, asyncIO(w.Write, nil), 0, io.ErrClosedPipe)
}

func TestPipeCloseWithNilError(t *testing.T) {
	r, w := Pipe()
	if err := w.CloseWithError(nil); err != nil {
		t.Fatal(err)
	}
	w.CloseWithError(errors.New("too late"))
	checkIO(t, asyncIO(r.Read, nil), 0, io.EOF)
	r.Close()

	r, w = Pipe()
	if err := r.CloseWithError(nil); err != nil {
		t.Fatal(err)
	}
	r.CloseWithError(errors.New("too late"))
	checkIO(t, asyncIO(w.Write, nil), 0, io.ErrClosedPipe)
	w.Close()
}

func TestPipeConcurrentCloseWithError(t *testing.T) {
	r, w := Pipe()
	first, second := errors.New("first"), errors.New("second")
	start := make(chan struct{})
	done := make(chan error, 2)
	for _, cause := range []error{first, second} {
		go func(err error) {
			<-start
			done <- w.CloseWithError(err)
		}(cause)
	}
	close(start)
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	_, got := r.Read(nil)
	if got != first && got != second {
		t.Fatalf("unexpected close error %v", got)
	}
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	checkIO(t, asyncIO(r.Read, nil), 0, got)
	r.Close()
}
