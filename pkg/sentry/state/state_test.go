// Copyright 2026 The gVisor Authors.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package state

import (
	"bytes"
	goContext "context"
	"errors"
	"io"
	"testing"
	"time"

	"gvisor.dev/gvisor/pkg/context"
	"gvisor.dev/gvisor/pkg/sentry/state/stateio"
)

type trackingAsyncWriter struct {
	stateio.AsyncWriter
	finalizeCalled bool
	closeCalled    bool
}

func (w *trackingAsyncWriter) Finalize() error {
	w.finalizeCalled = true
	return w.AsyncWriter.Finalize()
}

func (w *trackingAsyncWriter) Close() error {
	w.closeCalled = true
	return w.AsyncWriter.Close()
}

type chunkRecordWriter struct {
	chunkSizes []int
	cancelAt   int
	cancel     func()
	shortWrite bool
	zeroWrite  bool
	abortedErr error
	closed     bool
}

func (w *chunkRecordWriter) Write(p []byte) (int, error) {
	w.chunkSizes = append(w.chunkSizes, len(p))
	if w.zeroWrite {
		return 0, nil
	}
	if w.cancelAt > 0 && len(w.chunkSizes) == w.cancelAt && w.cancel != nil {
		w.cancel()
	}
	if w.shortWrite && len(p) > 1 {
		return len(p) / 2, nil
	}
	return len(p), nil
}

func (w *chunkRecordWriter) Abort(err error) {
	if w.abortedErr == nil {
		w.abortedErr = err
	}
}

func (w *chunkRecordWriter) Close() error {
	w.closed = true
	return nil
}

func TestCtxWriteCloserChunkSplitting(t *testing.T) {
	t.Run("splits_large_write_and_cancels_mid_write", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		base := &chunkRecordWriter{cancelAt: 2, cancel: cancel}
		w := &ctxWriteCloser{ctx: ctx, base: base}

		buf := make([]byte, 2*ctxWriteMaxChunkSize+1024)
		n, err := w.Write(buf)
		if !errors.Is(err, goContext.Canceled) {
			t.Fatalf("Write() err = %v, want %v", err, goContext.Canceled)
		}
		if n != 2*ctxWriteMaxChunkSize {
			t.Errorf("Write() n = %d, want %d", n, 2*ctxWriteMaxChunkSize)
		}
		if len(base.chunkSizes) != 2 || base.chunkSizes[0] != ctxWriteMaxChunkSize || base.chunkSizes[1] != ctxWriteMaxChunkSize {
			t.Errorf("chunkSizes = %v, want [%d %d]", base.chunkSizes, ctxWriteMaxChunkSize, ctxWriteMaxChunkSize)
		}
		if !errors.Is(base.abortedErr, goContext.Canceled) {
			t.Errorf("base.abortedErr = %v, want %v", base.abortedErr, goContext.Canceled)
		}
	})

	t.Run("completes_large_write_with_partial_writes", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		base := &chunkRecordWriter{shortWrite: true}
		w := &ctxWriteCloser{ctx: ctx, base: base}

		buf := make([]byte, ctxWriteMaxChunkSize+100)
		n, err := w.Write(buf)
		if err != nil {
			t.Fatalf("Write() err = %v, want nil", err)
		}
		if n != len(buf) {
			t.Errorf("Write() n = %d, want %d", n, len(buf))
		}
		if base.abortedErr != nil {
			t.Errorf("base.abortedErr = %v, want nil", base.abortedErr)
		}
	})

	t.Run("zero_length_progress_returns_short_write", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		base := &chunkRecordWriter{zeroWrite: true}
		w := &ctxWriteCloser{ctx: ctx, base: base}

		if _, err := w.Write([]byte("x")); !errors.Is(err, io.ErrShortWrite) {
			t.Fatalf("Write() = %v, want %v", err, io.ErrShortWrite)
		}
	})
}

func TestCtxWriteCloserCloseReturnsCtxErrAfterAbortingBufWriter(t *testing.T) {
	for _, tc := range []struct {
		name       string
		writeBytes int
	}{
		{name: "zero_buffered_bytes", writeBytes: 0},
		{name: "buffered_bytes_pending", writeBytes: 1024},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var out bytes.Buffer
			aw := &trackingAsyncWriter{
				AsyncWriter: stateio.NewIOWriter(&out, 4096, 1 /* maxRanges */, 2 /* maxParallel */),
			}
			bw, err := stateio.NewBufWriter(aw, 8192)
			if err != nil {
				t.Fatalf("NewBufWriter: %v", err)
			}
			ctx, cancel := context.WithDeadline(context.Background(), time.Now().Add(time.Hour))
			w := &ctxWriteCloser{ctx: ctx, base: bw}
			if tc.writeBytes > 0 {
				if _, err := w.Write(bytes.Repeat([]byte{0x42}, tc.writeBytes)); err != nil {
					t.Fatalf("Write: %v", err)
				}
			}
			// Cancel right before Close so Close() must abort BufWriter and
			// propagate the cancellation error instead of returning nil.
			cancel()
			if err := w.Close(); !errors.Is(err, goContext.Canceled) {
				t.Fatalf("Close() = %v, want %v", err, goContext.Canceled)
			}
			if aw.finalizeCalled {
				t.Error("Finalize() was called on BufWriter after ctx canceled before Close")
			}
			if !aw.closeCalled {
				t.Error("Close() was not called on BufWriter")
			}
		})
	}
}
