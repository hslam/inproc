// Copyright (c) 2026 Meng Huang (mhboy@outlook.com)
// This package is licensed under a MIT license that can be found in the LICENSE file.

package inproc

import "time"

// PipeReader is the read end of a pipe. Use Pipe to create it.
type PipeReader struct{ pipe }

// Read waits for a write and copies up to len(b) bytes into b.
// If the read times out, it returns os.ErrDeadlineExceeded.
func (r *PipeReader) Read(b []byte) (int, error) {
	return r.pipe.read(b)
}

// Close closes the read end and unblocks pending reads and writes.
// Subsequent reads and writes return io.ErrClosedPipe.
func (r *PipeReader) Close() error {
	r.pipe.close(closedRead)
	return nil
}

// SetReadDeadline sets the deadline for pending and future reads.
// A zero time clears the deadline. If this end is closed, it returns
// net.ErrClosed. If only the other end is closed, it has no effect.
func (r *PipeReader) SetReadDeadline(t time.Time) error {
	return r.pipe.setDeadline(t, readSide)
}

// PipeWriter is the write end of a pipe. Use Pipe to create it.
type PipeWriter struct{ r PipeReader }

// Write waits for readers to copy b. It returns the number of bytes copied,
// with os.ErrDeadlineExceeded on timeout or io.ErrClosedPipe on close.
func (w *PipeWriter) Write(b []byte) (int, error) {
	return w.r.pipe.write(b)
}

// Close closes the write end and unblocks pending reads and writes.
// Further writes return io.ErrClosedPipe and the reader sees io.EOF.
func (w *PipeWriter) Close() error {
	w.r.pipe.close(closedWrite)
	return nil
}

// SetWriteDeadline sets the deadline for pending and future writes.
// A zero time clears the deadline. If this end is closed, it returns
// net.ErrClosed. If only the other end is closed, it has no effect.
func (w *PipeWriter) SetWriteDeadline(t time.Time) error {
	return w.r.pipe.setDeadline(t, writeSide)
}

// Pipe returns the read and write ends of a synchronous, unbuffered pipe.
// Both ends are safe for concurrent use. Writes do not interleave.
// A timeout leaves the pipe open.
func Pipe() (*PipeReader, *PipeWriter) {
	w := new(PipeWriter)
	w.r.pipe.init()
	return &w.r, w
}
