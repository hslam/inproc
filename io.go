// Copyright (c) 2026 Meng Huang (mhboy@outlook.com)
// This package is licensed under a MIT license that can be found in the LICENSE file.

package inproc

import "time"

// PipeReader is the read end of a pipe. Use Pipe to create it.
type PipeReader struct{ pipe }

// Read waits for a write and copies up to len(b) bytes into b.
// If the read times out, it returns os.ErrDeadlineExceeded.
// If the read end is closed, it returns io.ErrClosedPipe. If only the write
// end is closed, Read returns the write end's close error, or io.EOF if none.
func (r *PipeReader) Read(b []byte) (int, error) {
	return r.pipe.read(b)
}

// Close closes the read end and unblocks pending reads and writes.
// Subsequent reads and writes return io.ErrClosedPipe.
func (r *PipeReader) Close() error {
	return r.CloseWithError(nil)
}

// CloseWithError closes the read end and unblocks pending reads and writes.
// Subsequent reads return io.ErrClosedPipe. While the write end remains open,
// writes return err, or io.ErrClosedPipe if err is nil. Only the first close
// records an error, though the other end can still be closed later.
// CloseWithError always returns nil.
func (r *PipeReader) CloseWithError(err error) error {
	r.pipe.close(closedRead, err)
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
// with os.ErrDeadlineExceeded on timeout, or io.ErrClosedPipe on close.
// If only the read end closed with an error, it returns that error.
func (w *PipeWriter) Write(b []byte) (int, error) {
	return w.r.pipe.write(b)
}

// Close closes the write end and unblocks pending reads and writes.
// Further writes return io.ErrClosedPipe and the reader sees io.EOF.
func (w *PipeWriter) Close() error {
	return w.CloseWithError(nil)
}

// CloseWithError closes the write end and unblocks pending reads and writes.
// Further writes return io.ErrClosedPipe. While the read end remains open,
// reads return err, or io.EOF if err is nil. Only the first close records an
// error, though the other end can still be closed later.
// CloseWithError always returns nil.
func (w *PipeWriter) CloseWithError(err error) error {
	w.r.pipe.close(closedWrite, err)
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
