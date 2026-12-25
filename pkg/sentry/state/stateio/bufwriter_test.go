// Copyright 2025 The gVisor Authors.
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

package stateio

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"testing"

	"gvisor.dev/gvisor/pkg/cleanup"
	"gvisor.dev/gvisor/pkg/rand"
)

// bytesBufferReader wraps bytes.Buffer to hide bytes.Buffer.WriteTo, ensuring
// that io.CopyBuffer performs a buffered copy.
type bytesBufferReader struct {
	b bytes.Buffer
}

// Read implements io.Reader.Read.
func (r *bytesBufferReader) Read(src []byte) (int, error) {
	return r.b.Read(src)
}

func TestBufWriter(t *testing.T) {
	const dataLen = 32 << 10 // 32 KiB
	data := make([]byte, dataLen)
	_, _ = rand.Read(data)

	for _, maxWriteBytes := range []int{dataLen / 64, dataLen / 32, dataLen / 2, dataLen, dataLen * 2} {
		for _, maxParallel := range []int{1, 2, 32, 64} {
			for _, maxBufSize := range []int{0, maxWriteBytes - 1, 2*maxWriteBytes + 1} {
				for _, writeBytes := range []int{maxWriteBytes - 2, maxWriteBytes - 1, maxWriteBytes, maxWriteBytes + 1, maxWriteBytes * maxParallel, maxWriteBytes*maxParallel + 1} {
					t.Run(fmt.Sprintf("MaxWriteBytes%d_MaxParallel%d_MaxBufSize%d_WriteBytes%d", maxWriteBytes, maxParallel, maxBufSize, writeBytes), func(t *testing.T) {
						b := bytes.NewBuffer(make([]byte, 0, dataLen))
						w, err := NewBufWriter(NewIOWriter(b, uint64(maxWriteBytes), 1 /* maxRanges */, maxParallel), maxBufSize)
						if err != nil {
							t.Fatalf("NewBufWriter failed: %v", err)
						}
						cu := cleanup.Make(func() { w.Close() })
						defer cu.Clean()
						r := bytes.NewReader(data)
						copyBuf := make([]byte, writeBytes)
						n, err := io.CopyBuffer(w, r, copyBuf)
						if n != dataLen || err != nil {
							t.Fatalf("io.CopyBuffer: got (%d, %v), want (%d, nil)", n, err, dataLen)
						}
						err = w.Close()
						cu.Release()
						if err != nil {
							t.Fatalf("BufWriter.Close failed: %v", err)
						}
						if !bytes.Equal(data, b.Bytes()) {
							t.Errorf("Bytes differ")
						}
					})
				}
			}
		}
	}
}

type trackingAsyncWriter struct {
	AsyncWriter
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

func TestBufWriterAbortSkipsFinalize(t *testing.T) {
	firstErr := errors.New("aborted")
	secondErr := errors.New("second")
	for _, tc := range []struct {
		name       string
		writeBytes int
		abortErr   error
		wantErr    error
	}{
		{name: "partial_buffer", writeBytes: 7, abortErr: firstErr, wantErr: firstErr},
		{name: "empty_buffer", writeBytes: 0, abortErr: firstErr, wantErr: firstErr},
		{name: "inflight_chunks", writeBytes: 10000, abortErr: firstErr, wantErr: firstErr},
		{name: "nil_error_defaults_canceled", writeBytes: 7, abortErr: nil, wantErr: context.Canceled},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var out bytes.Buffer
			aw := &trackingAsyncWriter{
				AsyncWriter: NewIOWriter(&out, 4096, 1 /* maxRanges */, 2 /* maxParallel */),
			}
			w, err := NewBufWriter(aw, 8192)
			if err != nil {
				t.Fatalf("NewBufWriter: %v", err)
			}
			if tc.writeBytes > 0 {
				if _, err := w.Write(bytes.Repeat([]byte{0x11}, tc.writeBytes)); err != nil {
					t.Fatalf("Write: %v", err)
				}
			}
			w.Abort(tc.abortErr)
			// Subsequent Abort calls must preserve the first error.
			w.Abort(secondErr)
			if _, err := w.Write([]byte("more")); !errors.Is(err, tc.wantErr) {
				t.Fatalf("Write after Abort = %v, want %v", err, tc.wantErr)
			}
			if err := w.Close(); err != nil {
				t.Fatalf("Close after Abort = %v, want nil", err)
			}
			if aw.finalizeCalled {
				t.Error("Finalize() was called on aborted BufWriter")
			}
			if !aw.closeCalled {
				t.Error("Close() was not called on aborted BufWriter")
			}
		})
	}
}
