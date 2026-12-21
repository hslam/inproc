// Copyright (c) 2026 Meng Huang (mhboy@outlook.com)
// This package is licensed under a MIT license that can be found in the LICENSE file.

package inproc

import (
	"io"
	"net"
	"sync"
	"testing"
)

type pipeBenchmark struct {
	name                string
	writers, readers    int
	writeSize, readSize int
}

// Writers (W) and readers (R) share one pipe. The writers split b.N writes.
// One operation is a Write, including the reads needed to consume all its bytes.
func BenchmarkPipe(b *testing.B) {
	for _, tc := range []pipeBenchmark{
		{"1W1R/64B", 1, 1, 64, 64},
		{"8W1R/64B", 8, 1, 64, 64},
		{"64W1R/64B", 64, 1, 64, 64},
		{"1W8R/64B", 1, 8, 64, 64},
		{"1W64R/64B", 1, 64, 64, 64},
		{"8W8R/64B", 8, 8, 64, 64},
		{"64W64R/64B", 64, 64, 64, 64},
		{"1W1R/4KiB", 1, 1, 4096, 4096},
		{"1W1R/4KiB-in-1KiB-reads", 1, 1, 4096, 1024},
		{"64W1R/4KiB-in-1KiB-reads", 64, 1, 4096, 1024},
		{"1W64R/4KiB-in-1KiB-reads", 1, 64, 4096, 1024},
		{"64W64R/4KiB-in-1KiB-reads", 64, 64, 4096, 1024},
		{"1W1R/32KiB", 1, 1, 32768, 32768},
		{"8W8R/32KiB", 8, 8, 32768, 32768},
	} {
		b.Run(tc.name+"/io.Pipe", func(b *testing.B) {
			r, w := io.Pipe()
			tc.run(b, r, w)
		})
		b.Run(tc.name+"/net.Pipe", func(b *testing.B) {
			r, w := net.Pipe()
			tc.run(b, r, w)
		})
		b.Run(tc.name+"/inproc.Pipe", func(b *testing.B) {
			r, w := Pipe()
			tc.run(b, r, w)
		})
	}
}

func (tc pipeBenchmark) run(b *testing.B, r io.ReadCloser, w io.WriteCloser) {
	start := make(chan struct{})
	var ready, readerWG, writerWG sync.WaitGroup
	ready.Add(tc.readers + tc.writers)
	readerWG.Add(tc.readers)
	for i := 0; i < tc.readers; i++ {
		go func() {
			defer readerWG.Done()
			buf := make([]byte, tc.readSize)
			ready.Done()
			<-start
			for {
				n, err := r.Read(buf)
				if n == 0 && err == io.EOF {
					return
				}
				if err != nil || n != len(buf) {
					b.Errorf("Read returned (%d, %v), want (%d, nil)", n, err, len(buf))
					r.Close()
					return
				}
			}
		}()
	}
	writerWG.Add(tc.writers)
	for i := 0; i < tc.writers; i++ {
		go func(id int) {
			defer writerWG.Done()
			buf := make([]byte, tc.writeSize)
			ready.Done()
			<-start
			for j := id; j < b.N; j += tc.writers {
				if n, err := w.Write(buf); err != nil || n != len(buf) {
					b.Errorf("Write returned (%d, %v), want (%d, nil)", n, err, len(buf))
					return
				}
			}
		}(i)
	}
	ready.Wait()
	b.ReportAllocs()
	b.SetBytes(int64(tc.writeSize))
	b.ResetTimer()
	close(start)
	writerWG.Wait()
	b.StopTimer()
	w.Close()
	readerWG.Wait()
	r.Close()
}
