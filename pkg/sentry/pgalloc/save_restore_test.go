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

package pgalloc

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"runtime"
	"slices"
	"sync/atomic"
	"testing"
	"time"

	"golang.org/x/sys/unix"
	"gvisor.dev/gvisor/pkg/errors/linuxerr"
	"gvisor.dev/gvisor/pkg/hostarch"
	"gvisor.dev/gvisor/pkg/memutil"
	"gvisor.dev/gvisor/pkg/sentry/memmap"
	"gvisor.dev/gvisor/pkg/sentry/state/stateio"
)

// openSaveTestFile returns a file in dir, or a memfd if dir is empty.
func openSaveTestFile(tb testing.TB, dir string) *os.File {
	tb.Helper()
	if dir == "" {
		fd, err := memutil.CreateMemFD("pgalloc-save-test", 0)
		if err != nil {
			tb.Fatalf("CreateMemFD: %v", err)
		}
		return os.NewFile(uintptr(fd), "pgalloc-save-test")
	}
	file, err := os.CreateTemp(dir, "pgalloc-save-test")
	if err != nil {
		tb.Fatalf("CreateTemp: %v", err)
	}
	return file
}

func newSaveTestMemoryFileWithOpts(t *testing.T, dir string, opts MemoryFileOpts) *MemoryFile {
	t.Helper()
	file := openSaveTestFile(t, dir)
	opts.DelayedEviction = DelayedEvictionDisabled
	opts.DisableMemoryAccounting = true
	f, err := NewMemoryFile(file, opts)
	if err != nil {
		file.Close()
		t.Fatalf("NewMemoryFile: %v", err)
	}
	t.Cleanup(f.Destroy)
	return f
}

// newSaveTestMemoryFile returns a MemoryFile backed by a file in dir, or by a
// memfd if dir is empty.
func newSaveTestMemoryFile(t *testing.T, dir string, diskBacked bool) *MemoryFile {
	t.Helper()
	return newSaveTestMemoryFileWithOpts(t, dir, MemoryFileOpts{DiskBackedFile: diskBacked})
}

func allocateSaveTestPages(t *testing.T, f *MemoryFile) memmap.FileRange {
	t.Helper()
	fr, err := f.Allocate(16*uint64(hostarch.PageSize), AllocOpts{Mode: AllocateUncommitted})
	if err != nil {
		t.Fatalf("Allocate: %v", err)
	}
	t.Cleanup(func() { f.DecRef(fr) })
	return fr
}

// writeMappedPage writes b to byte 17 of the given page through f's mapping
// rather than with pwrite(2), so the page stays dirty in the page cache.
func writeMappedPage(f *MemoryFile, fr memmap.FileRange, page int, b byte) {
	start := fr.Start + uint64(page)*uint64(hostarch.PageSize)
	f.forEachMappingSlice(memmap.FileRange{Start: start, End: start + uint64(hostarch.PageSize)}, func(bs []byte) {
		bs[17] = b
	})
}

func pwritePage(t *testing.T, f *MemoryFile, fr memmap.FileRange, page int, b byte) {
	t.Helper()
	buf := make([]byte, hostarch.PageSize)
	buf[17] = b
	if _, err := unix.Pwrite(f.FD(), buf, int64(fr.Start)+int64(page*int(hostarch.PageSize))); err != nil {
		t.Fatalf("Pwrite page %d: %v", page, err)
	}
}

func TestHostFileDataSeeker(t *testing.T) {
	f := newSaveTestMemoryFile(t, "", true /* diskBacked */)
	fr := allocateSaveTestPages(t, f)
	pwritePage(t, f, fr, 2, 1)
	pwritePage(t, f, fr, 3, 1)
	pwritePage(t, f, fr, 9, 1)
	pwritePage(t, f, fr, 12, 0)
	page := func(n uint64) uint64 { return fr.Start + n*uint64(hostarch.PageSize) }
	d := f.newHostFileDataSeeker()
	if d == nil {
		t.Fatal("newHostFileDataSeeker returned nil for a disk-backed file on tmpfs")
	}
	for _, call := range []struct {
		off  uint64
		want memmap.FileRange
	}{
		{off: page(0), want: memmap.FileRange{page(2), page(4)}},
		{off: page(3), want: memmap.FileRange{page(3), page(4)}},
		{off: page(4), want: memmap.FileRange{page(9), page(10)}},
		{off: page(10), want: memmap.FileRange{page(12), page(13)}},
		{off: page(13), want: memmap.FileRange{f.TotalSize(), f.TotalSize()}},
		{off: page(15), want: memmap.FileRange{f.TotalSize(), f.TotalSize()}},
	} {
		got, err := d.dataAtOrAfter(call.off)
		if err != nil || got != call.want {
			t.Errorf("dataAtOrAfter(%#x): got (%v, %v), want (%v, nil)", call.off, got, err, call.want)
		}
	}

	r, w, err := os.Pipe()
	if err != nil {
		t.Fatalf("Pipe: %v", err)
	}
	w.Close()
	pipeMemFile := &MemoryFile{
		file: r,
		opts: MemoryFileOpts{DiskBackedFile: true},
	}
	if d := pipeMemFile.newHostFileDataSeeker(); d != nil {
		t.Errorf("newHostFileDataSeeker returned %v for a disk-backed file on pipefs, want nil", d)
	}
	r.Close()
	if d := pipeMemFile.newHostFileDataSeeker(); d != nil {
		t.Errorf("newHostFileDataSeeker returned %v for a closed file, want nil", d)
	}

	noSeekMemFile := newSaveTestMemoryFileWithOpts(t, "", MemoryFileOpts{DisableSeekData: true})
	if d := noSeekMemFile.newHostFileDataSeeker(); d != nil {
		t.Errorf("newHostFileDataSeeker() = %v, want nil when DisableSeekData is true", d)
	}
	noSeekDiskMemFile := newSaveTestMemoryFileWithOpts(t, "", MemoryFileOpts{
		DiskBackedFile:  true,
		DisableSeekData: true,
	})
	if d := noSeekDiskMemFile.newHostFileDataSeeker(); d != nil {
		t.Errorf("newHostFileDataSeeker() = %v, want nil for disk-backed file when DisableSeekData is true", d)
	}
}

func TestUnaccountedUsage(t *testing.T) {
	f := newSaveTestMemoryFile(t, "", false)

	// Wait for the releaser goroutine to release a waste page and go to sleep
	// (it holds f.mu from clearing f.haveWaste until it waits), then set
	// f.haveWaste so that DecRef doesn't wake it to release later waste pages.
	fr, err := f.Allocate(uint64(hostarch.PageSize), AllocOpts{Mode: AllocateUncommitted})
	if err != nil {
		t.Fatalf("Allocate: %v", err)
	}
	f.DecRef(fr)
	f.mu.Lock()
	for f.haveWaste {
		f.mu.Unlock()
		runtime.Gosched()
		f.mu.Lock()
	}
	f.haveWaste = true
	f.mu.Unlock()

	fr = allocateSaveTestPages(t, f)
	pwritePage(t, f, fr, 2, 1)
	pwritePage(t, f, fr, 3, 1)
	waste, err := f.Allocate(uint64(hostarch.PageSize), AllocOpts{Mode: AllocateUncommitted})
	if err != nil {
		t.Fatalf("Allocate: %v", err)
	}
	pwritePage(t, f, waste, 0, 1)
	f.DecRef(waste)

	if got, err := f.UnaccountedUsage(); err != nil || got != 3*uint64(hostarch.PageSize) {
		t.Errorf("UnaccountedUsage before scan: got (%d, %v), want (%d, nil)", got, err, 3*hostarch.PageSize)
	}
	if err := f.UpdateUsage(nil); err != nil {
		t.Fatalf("UpdateUsage: %v", err)
	}
	// Scans count committed used pages, but skip waste pages.
	if got, err := f.UnaccountedUsage(); err != nil || got != uint64(hostarch.PageSize) {
		t.Errorf("UnaccountedUsage after scan: got (%d, %v), want (%d, nil)", got, err, hostarch.PageSize)
	}

	// If knownCommittedBytes exceeds TotalUsage (e.g. if the host reclaimed
	// pages), UnaccountedUsage clamps to 0.
	f.mu.Lock()
	f.knownCommittedBytes = 10 * uint64(hostarch.PageSize)
	f.mu.Unlock()
	if got, err := f.UnaccountedUsage(); err != nil || got != 0 {
		t.Errorf("UnaccountedUsage when total < known: got (%d, %v), want (0, nil)", got, err)
	}

	// If the backing file is closed, UnaccountedUsage returns an error.
	f.file.Close()
	if _, err := f.UnaccountedUsage(); err == nil {
		t.Errorf("UnaccountedUsage on closed file succeeded, want error")
	}
}

func TestSaveToPreservesContents(t *testing.T) {
	for _, tc := range []struct {
		name            string
		diskBacked      bool
		disableSeekData bool
		exclude         bool
		wantCommitted   uint64
	}{
		{name: "memfd", wantCommitted: 3 * uint64(hostarch.PageSize)},
		{name: "memfd_without_seek_data", disableSeekData: true, wantCommitted: 3 * uint64(hostarch.PageSize)},
		{name: "memfd excluding committed zero pages", exclude: true, wantCommitted: 2 * uint64(hostarch.PageSize)},
		{name: "disk-backed", diskBacked: true, wantCommitted: 3 * uint64(hostarch.PageSize)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var dir string
			if tc.diskBacked {
				dir = t.TempDir()
			}
			f := newSaveTestMemoryFileWithOpts(t, dir, MemoryFileOpts{
				DiskBackedFile:  tc.diskBacked,
				DisableSeekData: tc.disableSeekData,
			})
			fr := allocateSaveTestPages(t, f)
			pwritePage(t, f, fr, 2, 1)
			pwritePage(t, f, fr, 13, 2)
			if err := f.SaveTo(context.Background(), io.Discard, &SaveOpts{}); err != nil {
				t.Fatalf("first SaveTo: %v", err)
			}
			pwritePage(t, f, fr, 9, 0)
			pwritePage(t, f, fr, 13, 0)
			writeMappedPage(f, fr, 5, 3)
			want := make([]byte, fr.Length())
			want[2*hostarch.PageSize+17] = 1
			want[5*hostarch.PageSize+17] = 3

			var checkpoint bytes.Buffer
			if err := f.SaveTo(context.Background(), &checkpoint, &SaveOpts{ExcludeCommittedZeroPages: tc.exclude}); err != nil {
				t.Fatalf("SaveTo: %v", err)
			}
			if got := f.knownCommittedBytes; got != tc.wantCommitted {
				t.Errorf("knownCommittedBytes: got %d, want %d", got, tc.wantCommitted)
			}

			restored := newSaveTestMemoryFile(t, dir, tc.diskBacked)
			if err := restored.LoadFrom(context.Background(), &checkpoint, &LoadOpts{}); err != nil {
				t.Fatalf("LoadFrom: %v", err)
			}
			t.Cleanup(func() { restored.DecRef(fr) })
			restored.forEachMappingSlice(fr, func(bs []byte) {
				if !bytes.Equal(bs, want) {
					t.Error("restored contents differ from saved contents")
				}
			})
		})
	}
}

func saveTestPageFiles(t *testing.T, f *MemoryFile, exclude bool) ([]byte, []byte) {
	t.Helper()
	var metadata bytes.Buffer
	var pages bytes.Buffer
	saveDone := make(chan error, 1)
	apfs, err := StartAsyncPagesFileSave(
		stateio.NewIOWriter(&pages, uint64(hostarch.PageSize), 1 /* maxRanges */, 2 /* maxParallel */),
		func(err error) { saveDone <- err },
	)
	if err != nil {
		t.Fatalf("StartAsyncPagesFileSave: %v", err)
	}
	saveErr := f.SaveTo(context.Background(), &metadata, &SaveOpts{
		ExcludeCommittedZeroPages: exclude,
		PagesFile:                 apfs,
	})
	apfs.MemoryFilesDone()
	asyncErr := <-saveDone
	if saveErr != nil {
		t.Fatalf("SaveTo: %v", saveErr)
	}
	if asyncErr != nil {
		t.Fatalf("asynchronous page save: %v", asyncErr)
	}
	if got, want := uint64(pages.Len()), f.knownCommittedBytes; got != want {
		t.Fatalf("pages file length is %d, want %d", got, want)
	}
	return metadata.Bytes(), pages.Bytes()
}

func TestAsyncSaveToPreservesContents(t *testing.T) {
	for _, tc := range []struct {
		name          string
		diskBacked    bool
		exclude       bool
		wantCommitted uint64
	}{
		{name: "memfd", wantCommitted: 2 * uint64(hostarch.PageSize)},
		{name: "memfd excluding committed zero pages", exclude: true, wantCommitted: uint64(hostarch.PageSize)},
		{name: "disk-backed", diskBacked: true, wantCommitted: 2 * uint64(hostarch.PageSize)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var dir string
			if tc.diskBacked {
				dir = t.TempDir()
			}
			f := newSaveTestMemoryFile(t, dir, tc.diskBacked)
			fr := allocateSaveTestPages(t, f)
			pwritePage(t, f, fr, 2, 1)
			pwritePage(t, f, fr, 13, 2)

			saveTestPageFiles(t, f, false)
			pwritePage(t, f, fr, 9, 0)
			pwritePage(t, f, fr, 13, 0)
			want := make([]byte, fr.Length())
			want[2*hostarch.PageSize+17] = 1
			metadata, pages := saveTestPageFiles(t, f, tc.exclude)
			if got := f.knownCommittedBytes; got != tc.wantCommitted {
				t.Errorf("knownCommittedBytes: got %d, want %d", got, tc.wantCommitted)
			}

			restored := newSaveTestMemoryFile(t, dir, tc.diskBacked)
			loadDone := make(chan error, 1)
			apfl, err := StartAsyncPagesFileLoad(
				stateio.NewIOReader(bytes.NewReader(pages), uint64(hostarch.PageSize), 1 /* maxRanges */, 2 /* maxParallel */),
				func(err error) { loadDone <- err },
				nil,
				AsyncPagesFileLoadOpts{},
			)
			if err != nil {
				t.Fatalf("StartAsyncPagesFileLoad: %v", err)
			}
			loadErr := restored.LoadFrom(context.Background(), bytes.NewReader(metadata), &LoadOpts{PagesFile: apfl})
			apfl.MemoryFilesDone()
			asyncErr := <-loadDone
			if loadErr != nil {
				t.Fatalf("LoadFrom: %v", loadErr)
			}
			if asyncErr != nil {
				t.Fatalf("asynchronous page load: %v", asyncErr)
			}
			t.Cleanup(func() { restored.DecRef(fr) })
			restored.forEachMappingSlice(fr, func(bs []byte) {
				if !bytes.Equal(bs, want) {
					t.Error("restored contents differ from saved contents")
				}
			})
		})
	}
}

// TestSaveToExitAfterSaving checks that SaveTo leaves zero pages that are
// committed on the host in place only if the sentry exits after saving.
func TestSaveToExitAfterSaving(t *testing.T) {
	for _, tc := range []struct {
		name            string
		exitAfterSaving bool
		disableSeekData bool
		wantDecommitted bool
	}{
		{name: "resume", wantDecommitted: true},
		{name: "exit after saving", exitAfterSaving: true},
		{name: "exit_after_saving_without_seek_data", exitAfterSaving: true, disableSeekData: true, wantDecommitted: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newSaveTestMemoryFileWithOpts(t, "", MemoryFileOpts{DisableSeekData: tc.disableSeekData})
			fr := allocateSaveTestPages(t, f)
			pwritePage(t, f, fr, 2, 1)
			pwritePage(t, f, fr, 5, 0)
			if err := f.SaveTo(context.Background(), io.Discard, &SaveOpts{ExitAfterSaving: tc.exitAfterSaving}); err != nil {
				t.Fatalf("SaveTo: %v", err)
			}
			if got, want := f.knownCommittedBytes, uint64(hostarch.PageSize); got != want {
				t.Errorf("knownCommittedBytes: got %d, want %d", got, want)
			}
			off := int64(fr.Start) + 5*int64(hostarch.PageSize)
			data, err := unix.Seek(f.FD(), off, unix.SEEK_DATA)
			if err != nil && err != unix.ENXIO {
				t.Fatalf("lseek(SEEK_DATA): %v", err)
			}
			if decommitted := err == unix.ENXIO || data != off; decommitted != tc.wantDecommitted {
				t.Errorf("zero page decommitted: got %t, want %t", decommitted, tc.wantDecommitted)
			}
		})
	}
}

// BenchmarkSaveToCommittedZeroPages measures SaveTo for a 256 MiB MemoryFile
// whose pages are all committed, with one of every 16 pages nonzero.
func BenchmarkSaveToCommittedZeroPages(b *testing.B) {
	const size = 256 << 20
	for _, bc := range []struct {
		name            string
		exitAfterSaving bool
	}{
		{name: "resume"},
		{name: "exit-after-saving", exitAfterSaving: true},
	} {
		b.Run(bc.name, func(b *testing.B) {
			b.SetBytes(size)
			for i := 0; i < b.N; i++ {
				b.StopTimer()
				fd, err := memutil.CreateMemFD("pgalloc-save-bench", 0)
				if err != nil {
					b.Fatalf("CreateMemFD: %v", err)
				}
				f, err := NewMemoryFile(os.NewFile(uintptr(fd), "pgalloc-save-bench"), MemoryFileOpts{
					DelayedEviction:         DelayedEvictionDisabled,
					DisableMemoryAccounting: true,
				})
				if err != nil {
					b.Fatalf("NewMemoryFile: %v", err)
				}
				fr, err := f.Allocate(size, AllocOpts{Mode: AllocateUncommitted})
				if err != nil {
					b.Fatalf("Allocate: %v", err)
				}
				page := 0
				f.forEachMappingSlice(fr, func(bs []byte) {
					for off := 0; off < len(bs); off += int(hostarch.PageSize) {
						if page%16 == 0 {
							bs[off] = 1
						} else {
							bs[off] = 0
						}
						page++
					}
				})
				b.StartTimer()
				if err := f.SaveTo(context.Background(), io.Discard, &SaveOpts{ExitAfterSaving: bc.exitAfterSaving}); err != nil {
					b.Fatalf("SaveTo: %v", err)
				}
				b.StopTimer()
				f.DecRef(fr)
				f.Destroy()
			}
		})
	}
}

// BenchmarkSaveToDiskBacked measures SaveTo for a 256 MiB disk-backed
// MemoryFile with 1% or all of its pages written through its mapping.
func BenchmarkSaveToDiskBacked(b *testing.B) {
	const size = 256 << 20
	pages := size / int(hostarch.PageSize)
	dir := b.TempDir()
	for _, bc := range []struct {
		file    string
		dir     string
		percent int
	}{
		{file: "memfd", percent: 1},
		{file: "memfd", percent: 100},
		{file: "tempdir", dir: dir, percent: 1},
		{file: "tempdir", dir: dir, percent: 100},
	} {
		b.Run(fmt.Sprintf("file=%s/written=%dpct", bc.file, bc.percent), func(b *testing.B) {
			for i := 0; i < b.N; i++ {
				b.StopTimer()
				file := openSaveTestFile(b, bc.dir)
				f, err := NewMemoryFile(file, MemoryFileOpts{
					DelayedEviction:         DelayedEvictionDisabled,
					DisableMemoryAccounting: true,
					DiskBackedFile:          true,
					DecommitOnDestroy:       true,
				})
				if err != nil {
					b.Fatalf("NewMemoryFile: %v", err)
				}
				fr, err := f.Allocate(size, AllocOpts{Mode: AllocateUncommitted})
				if err != nil {
					b.Fatalf("Allocate: %v", err)
				}
				for page := 0; page < pages; page += 100 / bc.percent {
					writeMappedPage(f, fr, page, 1)
				}
				b.StartTimer()
				if err := f.SaveTo(context.Background(), io.Discard, &SaveOpts{}); err != nil {
					b.Fatalf("SaveTo: %v", err)
				}
				b.StopTimer()
				f.DecRef(fr)
				f.Destroy()
			}
		})
	}
}

// shortPageBatch returns each set of queued reads together. If one is short,
// put it between the successful reads so that they straddle the error.
type shortPageBatch struct {
	stateio.AsyncReader
	queued int
	sizes  []uint64
}

func (r *shortPageBatch) AddRead(id int, off int64, file stateio.DestinationFile, fr memmap.FileRange, dst []byte) {
	r.queued++
	r.AsyncReader.AddRead(id, off, file, fr, dst)
}

func (r *shortPageBatch) AddReadv(id int, off int64, size uint64, file stateio.DestinationFile, frs []memmap.FileRange, dst []unix.Iovec) {
	r.queued++
	r.AsyncReader.AddReadv(id, off, size, file, frs, dst)
}

func (r *shortPageBatch) Wait(cs []stateio.Completion, _ int) ([]stateio.Completion, error) {
	cs, err := r.AsyncReader.Wait(cs, r.queued)
	r.queued = 0
	if len(cs) == 3 {
		for i, c := range cs {
			if c.Err != nil {
				cs[1], cs[i] = cs[i], cs[1]
				break
			}
		}
		r.sizes = []uint64{cs[0].N, cs[1].N, cs[2].N}
	}
	return cs, err
}

func TestAsyncLoadShortRead(t *testing.T) {
	page := uint64(hostarch.PageSize)
	src := newSaveTestMemoryFile(t, "", false)
	fr := allocateSaveTestPages(t, src)
	for i := range 3 {
		pwritePage(t, src, fr, i, 1)
	}
	meta, pages := saveTestPageFiles(t, src, false)
	reader := &shortPageBatch{AsyncReader: stateio.NewIOReader(bytes.NewReader(pages[:2*page+1]), page, 1, 3)}
	done := make(chan error, 1)
	loader, err := StartAsyncPagesFileLoad(reader, func(err error) { done <- err }, nil, AsyncPagesFileLoadOpts{})
	if err != nil {
		t.Fatal(err)
	}
	dst := newSaveTestMemoryFile(t, "", false)
	err = dst.LoadFrom(t.Context(), bytes.NewReader(meta), &LoadOpts{PagesFile: loader})
	loader.MemoryFilesDone()
	loadErr := <-done
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { dst.DecRef(fr) })
	if got, want := loadErr, linuxerr.EIO; got != want {
		t.Fatalf("page loader: got %v, want %v", got, want)
	}
	if got, want := reader.sizes, []uint64{page, 1, page}; !slices.Equal(got, want) {
		t.Fatalf("page reads: got %v, want %v", got, want)
	}
	if !dst.HasUniqueRef(fr) {
		t.Error("page loader still holds a reference after reporting EIO")
	}
}

type blockingPageReader struct {
	stateio.AsyncReader
	started chan struct{}
	release chan struct{}
}

func (r *blockingPageReader) Wait(cs []stateio.Completion, minCompletions int) ([]stateio.Completion, error) {
	select {
	case r.started <- struct{}{}:
	default:
	}
	<-r.release
	return r.AsyncReader.Wait(cs, minCompletions)
}

func TestSharedBytesDiscountsAsyncLoadTempRef(t *testing.T) {
	page := uint64(hostarch.PageSize)
	src := newSaveTestMemoryFile(t, "", false)
	fr := allocateSaveTestPages(t, src)
	// Leave page 0 and pages 3..15 uncommitted so only pages 1..2 receive
	// background restore reads with temporary references.
	pwritePage(t, src, fr, 1, 1)
	pwritePage(t, src, fr, 2, 2)
	meta, pages := saveTestPageFiles(t, src, false)

	dst := newSaveTestMemoryFile(t, "", false)
	reader := &blockingPageReader{
		AsyncReader: stateio.NewIOReader(bytes.NewReader(pages), 2*page, 1, 1),
		started:     make(chan struct{}, 1),
		release:     make(chan struct{}),
	}
	released := false
	releaseOnce := func() {
		if !released {
			released = true
			close(reader.release)
		}
	}

	done := make(chan error, 1)
	loader, err := StartAsyncPagesFileLoad(reader, func(err error) { done <- err }, nil, AsyncPagesFileLoadOpts{})
	if err != nil {
		t.Fatal(err)
	}
	loaderWaited := false
	t.Cleanup(func() {
		releaseOnce()
		loader.MemoryFilesDone()
		if !loaderWaited {
			<-done
		}
	})

	if err := dst.LoadFrom(t.Context(), bytes.NewReader(meta), &LoadOpts{PagesFile: loader}); err != nil {
		t.Fatal(err)
	}
	loader.MemoryFilesDone()
	t.Cleanup(func() { dst.DecRef(fr) })

	<-reader.started
	loadedFR := memmap.FileRange{Start: fr.Start + page, End: fr.Start + 3*page}
	if dst.HasUniqueRef(loadedFR) {
		t.Error("HasUniqueRef returned true while async page load holds temporary reference")
	}
	if shared, pss := dst.SharedBytes(fr); shared != 0 || pss != 0 {
		t.Errorf("SharedBytes with sole mapper and in-flight load: got (%d, %d), want (0, 0)", shared, pss)
	}

	// Build a single merged unfree segment [0, 4*page) with refs=2 straddling
	// asyncLoadTempRefs [page, 3*page): pages 0 and 3 have 2 real refs, while
	// pages 1..2 have 1 real ref plus the loader's temporary ref.
	page0FR := memmap.FileRange{Start: fr.Start, End: fr.Start + page}
	page3FR := memmap.FileRange{Start: fr.Start + 3*page, End: fr.Start + 4*page}
	dst.IncRef(page0FR, 0)
	dst.IncRef(page3FR, 0)
	page0Refs, page3Refs := 1, 1
	t.Cleanup(func() {
		for range page0Refs {
			dst.DecRef(page0FR)
		}
		for range page3Refs {
			dst.DecRef(page3FR)
		}
	})
	wantShared2 := 2 * page
	wantPSS2 := 2 * (page << PSSShift / 2)
	if shared, pss := dst.SharedBytes(fr); shared != wantShared2 || pss != wantPSS2 {
		t.Errorf("SharedBytes with merged refs=2 segment straddling tempRef: got (%d, %d), want (%d, %d)", shared, pss, wantShared2, wantPSS2)
	}

	// Raise [0, 4*page) to a single merged unfree segment with refs=3: pages 0
	// and 3 have 3 real refs, while pages 1..2 have 2 real refs plus tempRef.
	dst.IncRef(page0FR, 0)
	page0Refs++
	dst.IncRef(page3FR, 0)
	page3Refs++
	dst.IncRef(loadedFR, 0)
	loadedExtraRef := true
	t.Cleanup(func() {
		if loadedExtraRef {
			dst.DecRef(loadedFR)
		}
	})
	wantShared3 := 4 * page
	wantPSS3 := 2*(page<<PSSShift/3) + 2*(page<<PSSShift/2)
	if shared, pss := dst.SharedBytes(fr); shared != wantShared3 || pss != wantPSS3 {
		t.Errorf("SharedBytes with merged refs=3 segment straddling tempRef: got (%d, %d), want (%d, %d)", shared, pss, wantShared3, wantPSS3)
	}

	releaseOnce()
	loaderWaited = true
	if loadErr := <-done; loadErr != nil {
		t.Fatalf("async page load: %v", loadErr)
	}
	if shared, pss := dst.SharedBytes(fr); shared != wantShared3 || pss != wantPSS3 {
		t.Errorf("SharedBytes after load completed: got (%d, %d), want (%d, %d)", shared, pss, wantShared3, wantPSS3)
	}

	dst.DecRef(loadedFR)
	loadedExtraRef = false
	for range page0Refs {
		dst.DecRef(page0FR)
	}
	page0Refs = 0
	for range page3Refs {
		dst.DecRef(page3FR)
	}
	page3Refs = 0
	if !dst.HasUniqueRef(fr) {
		t.Error("HasUniqueRef returned false after dropping extra references and completing load")
	}
	if shared, pss := dst.SharedBytes(fr); shared != 0 || pss != 0 {
		t.Errorf("SharedBytes after dropping extra references: got (%d, %d), want (0, 0)", shared, pss)
	}
}

// countdownContext is a context.Context that returns err on the failAt-th call
// to Err() (1-indexed), allowing deterministic mid-loop abort testing without
// timers.
type countdownContext struct {
	context.Context
	done   chan struct{}
	failAt int
	calls  int
	err    error
}

func newCountdownContext(failAt int, err error) *countdownContext {
	return &countdownContext{
		Context: context.Background(),
		done:    make(chan struct{}),
		failAt:  failAt,
		err:     err,
	}
}

func (c *countdownContext) Done() <-chan struct{} {
	return c.done
}

func (c *countdownContext) Err() error {
	c.calls++
	if c.calls >= c.failAt {
		return c.err
	}
	return nil
}

func assertMemAcctInvariants(t *testing.T, f *MemoryFile) {
	t.Helper()
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.isSaving {
		t.Error("f.isSaving = true after SaveTo returned, want false")
	}
	var committed uint64
	for seg := f.memAcct.FirstSegment(); seg.Ok(); seg = seg.NextSegment() {
		ma := seg.ValuePtr()
		if ma.commitSeq != 0 {
			t.Errorf("segment %v has commitSeq = %d, want 0", seg.Range(), ma.commitSeq)
		}
		if ma.knownCommitted {
			committed += seg.Range().Length()
		}
	}
	if committed != f.knownCommittedBytes {
		t.Errorf("sum of knownCommitted segments = %d, want f.knownCommittedBytes = %d", committed, f.knownCommittedBytes)
	}
}

func waitForWasteRelease(t *testing.T, f *MemoryFile) {
	t.Helper()
	f.mu.Lock()
	for f.haveWaste {
		f.mu.Unlock()
		runtime.Gosched()
		f.mu.Lock()
	}
	f.mu.Unlock()
}

func TestSaveToCanceledBeforeStart(t *testing.T) {
	for _, tc := range []struct {
		name    string
		makeCtx func() (context.Context, context.CancelFunc)
		wantErr error
	}{
		{
			name: "canceled",
			makeCtx: func() (context.Context, context.CancelFunc) {
				ctx, cancel := context.WithCancel(context.Background())
				cancel()
				return ctx, cancel
			},
			wantErr: context.Canceled,
		},
		{
			name: "deadline_exceeded",
			makeCtx: func() (context.Context, context.CancelFunc) {
				return context.WithDeadline(context.Background(), time.Now().Add(-time.Second))
			},
			wantErr: context.DeadlineExceeded,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newSaveTestMemoryFile(t, "", false /* diskBacked */)
			fr := allocateSaveTestPages(t, f)
			pwritePage(t, f, fr, 2, 0x42)

			ctx, cancel := tc.makeCtx()
			defer cancel()
			var aborted bytes.Buffer
			if err := f.SaveTo(ctx, &aborted, &SaveOpts{}); !errors.Is(err, tc.wantErr) {
				t.Fatalf("SaveTo() = %v, want %v", err, tc.wantErr)
			}
			if aborted.Len() != 0 {
				t.Errorf("aborted SaveTo wrote %d bytes, want 0", aborted.Len())
			}

			var checkpoint bytes.Buffer
			if err := f.SaveTo(context.Background(), &checkpoint, &SaveOpts{}); err != nil {
				t.Fatalf("subsequent SaveTo() = %v, want nil", err)
			}
			restored := newSaveTestMemoryFile(t, "", false /* diskBacked */)
			if err := restored.LoadFrom(context.Background(), &checkpoint, &LoadOpts{}); err != nil {
				t.Fatalf("LoadFrom() = %v, want nil", err)
			}
			t.Cleanup(func() { restored.DecRef(fr) })
			want := make([]byte, fr.Length())
			want[2*hostarch.PageSize+17] = 0x42
			restored.forEachMappingSlice(fr, func(bs []byte) {
				if !bytes.Equal(bs, want) {
					t.Error("restored contents differ after prior canceled SaveTo")
				}
			})
		})
	}
}

func TestSaveToCanceledDuringPass1(t *testing.T) {
	const numBlocks = 3
	allocSize := uint64(numBlocks) * uint64(saveCancelScanBytes)
	pagesPerBlock := int(uint64(saveCancelScanBytes) / uint64(hostarch.PageSize))

	for _, tc := range []struct {
		name       string
		diskBacked bool
		exclude    bool
		// fillBlocks specifies how many leading saveCancelScanBytes blocks to
		// fill with non-zero bytes so updatePendingFR stays non-zero across
		// the abort point (or dataSeeker spans multiple scan blocks).
		fillBlocks int
		preSave    bool
		// failAt is the 1-indexed ctx.Err() call that trips mid-pass-1.
		failAt int
	}{
		{
			name:       "memfd_all_nonzero_prefix_split",
			fillBlocks: 1,
			failAt:     4, // 1=entry, 2=after haveWaste, 3=block 0, 4=block 1
		},
		{
			name:   "memfd_mixed_zero_and_nonzero_prefix",
			failAt: 4, // 1=entry, 2=after haveWaste, 3=block 0, 4=block 1
		},
		{
			name:    "memfd_exclude_committed_zero_pages",
			exclude: true,
			preSave: true,
			failAt:  4, // 1=entry, 2=after haveWaste, 3=block 0, 4=block 1
		},
		{
			name:       "disk_backed_seek_data",
			diskBacked: true,
			fillBlocks: 2, // 4 MiB contiguous data so scanRange aborts at block 1
			failAt:     5, // 1=entry, 2=after haveWaste, 3=before dataAtOrAfter, 4=block 0, 5=block 1
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			// Use memfd (tmpfs) even when diskBacked=true so SEEK_DATA is
			// guaranteed supported regardless of the host /tmp filesystem.
			f := newSaveTestMemoryFileWithOpts(t, "", MemoryFileOpts{
				DiskBackedFile:  tc.diskBacked,
				DisableSeekData: !tc.diskBacked,
			})
			if tc.diskBacked && f.newHostFileDataSeeker() == nil {
				t.Fatal("newHostFileDataSeeker() = nil for disk-backed MemoryFile")
			}
			fr, err := f.Allocate(allocSize, AllocOpts{Mode: AllocateUncommitted})
			if err != nil {
				t.Fatalf("Allocate(%d): %v", allocSize, err)
			}
			t.Cleanup(func() { f.DecRef(fr) })

			// Populate pages across all three scan blocks.
			want := make([]byte, allocSize)
			if tc.fillBlocks > 0 {
				nonZeroPage := bytes.Repeat([]byte{0x11}, int(hostarch.PageSize))
				for p := 0; p < tc.fillBlocks*pagesPerBlock; p++ {
					off := int64(fr.Start) + int64(p*int(hostarch.PageSize))
					if _, err := unix.Pwrite(f.FD(), nonZeroPage, off); err != nil {
						t.Fatalf("Pwrite page %d: %v", p, err)
					}
					copy(want[p*int(hostarch.PageSize):(p+1)*int(hostarch.PageSize)], nonZeroPage)
				}
			} else {
				pwritePage(t, f, fr, 1, 0x22)
				want[1*int(hostarch.PageSize)+17] = 0x22
			}
			// Also write a page in block 2 so a subsequent SaveTo verifies
			// unscanned tail pages are preserved intact.
			tailPage := 2*pagesPerBlock + 5
			pwritePage(t, f, fr, tailPage, 0x77)
			want[tailPage*int(hostarch.PageSize)+17] = 0x77

			if tc.preSave {
				// Mark the whole range knownCommitted first by filling all
				// pages non-zero, saving, then zeroing block 0.
				nonZero := bytes.Repeat([]byte{0x33}, int(hostarch.PageSize))
				for p := 0; p < numBlocks*pagesPerBlock; p++ {
					off := int64(fr.Start) + int64(p*int(hostarch.PageSize))
					if _, err := unix.Pwrite(f.FD(), nonZero, off); err != nil {
						t.Fatalf("preSave Pwrite page %d: %v", p, err)
					}
					copy(want[p*int(hostarch.PageSize):(p+1)*int(hostarch.PageSize)], nonZero)
				}
				if err := f.SaveTo(context.Background(), io.Discard, &SaveOpts{}); err != nil {
					t.Fatalf("preSave SaveTo: %v", err)
				}
				zero := make([]byte, hostarch.PageSize)
				for p := 0; p < pagesPerBlock; p++ {
					off := int64(fr.Start) + int64(p*int(hostarch.PageSize))
					if _, err := unix.Pwrite(f.FD(), zero, off); err != nil {
						t.Fatalf("zero Pwrite page %d: %v", p, err)
					}
					clear(want[p*int(hostarch.PageSize) : (p+1)*int(hostarch.PageSize)])
				}
			}

			// Pre-populate non-zero commitSeq on all segments to verify the
			// abort path resets commitSeq on unscanned tail segments.
			f.mu.Lock()
			f.commitSeq = 7
			for seg := f.memAcct.FirstSegment(); seg.Ok(); seg = seg.NextSegment() {
				seg.ValuePtr().commitSeq = 7
			}
			f.mu.Unlock()

			ctx := newCountdownContext(tc.failAt, context.DeadlineExceeded)
			var aborted bytes.Buffer
			if err := f.SaveTo(ctx, &aborted, &SaveOpts{ExcludeCommittedZeroPages: tc.exclude}); !errors.Is(err, context.DeadlineExceeded) {
				t.Fatalf("SaveTo() = %v, want %v (ctx.calls=%d)", err, context.DeadlineExceeded, ctx.calls)
			}
			if ctx.calls != tc.failAt {
				t.Errorf("ctx.calls = %d, want %d", ctx.calls, tc.failAt)
			}
			if aborted.Len() != 0 {
				t.Errorf("pass-1 aborted SaveTo wrote %d bytes, want 0", aborted.Len())
			}
			if tc.diskBacked && f.knownCommittedBytes != saveCancelScanBytes {
				t.Errorf("knownCommittedBytes after block-1 scanRange abort = %d, want %d", f.knownCommittedBytes, saveCancelScanBytes)
			}
			assertMemAcctInvariants(t, f)

			// Subsequent full SaveTo + LoadFrom must succeed with identical
			// contents.
			var checkpoint bytes.Buffer
			if err := f.SaveTo(context.Background(), &checkpoint, &SaveOpts{ExcludeCommittedZeroPages: tc.exclude}); err != nil {
				t.Fatalf("subsequent SaveTo() = %v, want nil", err)
			}
			assertMemAcctInvariants(t, f)
			restored := newSaveTestMemoryFile(t, "", tc.diskBacked)
			if err := restored.LoadFrom(context.Background(), &checkpoint, &LoadOpts{}); err != nil {
				t.Fatalf("LoadFrom() = %v, want nil", err)
			}
			t.Cleanup(func() { restored.DecRef(fr) })
			got := make([]byte, 0, allocSize)
			restored.forEachMappingSlice(fr, func(bs []byte) {
				got = append(got, bs...)
			})
			if !bytes.Equal(got, want) {
				t.Error("restored contents differ after mid-pass-1 SaveTo abort")
			}
		})
	}
}

func TestSaveToCanceledPass1EdgeCases(t *testing.T) {
	t.Run("have_waste_loop", func(t *testing.T) {
		f := newSaveTestMemoryFile(t, "", false /* diskBacked */)
		// Synchronize with releaserMain (as in TestUnaccountedUsage) so it has
		// parked on its condvar before setting f.haveWaste = true.
		fr, err := f.Allocate(uint64(hostarch.PageSize), AllocOpts{Mode: AllocateUncommitted})
		if err != nil {
			t.Fatalf("Allocate: %v", err)
		}
		f.DecRef(fr)
		waitForWasteRelease(t, f)
		f.mu.Lock()
		f.haveWaste = true
		f.mu.Unlock()
		t.Cleanup(func() {
			f.mu.Lock()
			f.haveWaste = false
			f.mu.Unlock()
		})

		// 1=entry, 2=first haveWaste iteration passes (runs Unlock/Gosched/Lock),
		// 3=second haveWaste iteration aborts.
		ctx := newCountdownContext(3, context.DeadlineExceeded)
		if err := f.SaveTo(ctx, io.Discard, &SaveOpts{}); !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("SaveTo() = %v, want %v (calls=%d)", err, context.DeadlineExceeded, ctx.calls)
		}
		if ctx.calls != 3 {
			t.Errorf("ctx.calls = %d, want 3 (haveWaste loop must iterate)", ctx.calls)
		}
		assertMemAcctInvariants(t, f)
	})

	t.Run("already_committed_without_exclude_zero_pages", func(t *testing.T) {
		f := newSaveTestMemoryFile(t, "", false /* diskBacked */)
		pageSize := uint64(hostarch.PageSize)
		fr1, err := f.Allocate(4*pageSize, AllocOpts{Mode: AllocateUncommitted})
		if err != nil {
			t.Fatalf("Allocate fr1: %v", err)
		}
		t.Cleanup(func() { f.DecRef(fr1) })
		frGap, err := f.Allocate(pageSize, AllocOpts{Mode: AllocateUncommitted})
		if err != nil {
			t.Fatalf("Allocate frGap: %v", err)
		}
		fr2, err := f.Allocate(4*pageSize, AllocOpts{Mode: AllocateUncommitted})
		if err != nil {
			t.Fatalf("Allocate fr2: %v", err)
		}
		t.Cleanup(func() { f.DecRef(fr2) })
		f.DecRef(frGap)
		waitForWasteRelease(t, f)

		nonZero := bytes.Repeat([]byte{0x44}, int(pageSize))
		for _, fr := range []memmap.FileRange{fr1, fr2} {
			for off := fr.Start; off < fr.End; off += pageSize {
				if _, err := unix.Pwrite(f.FD(), nonZero, int64(off)); err != nil {
					t.Fatalf("Pwrite(%d): %v", off, err)
				}
			}
		}
		// Mark both segments knownCommitted.
		if err := f.SaveTo(context.Background(), io.Discard, &SaveOpts{}); err != nil {
			t.Fatalf("preSave SaveTo: %v", err)
		}
		f.mu.Lock()
		f.commitSeq = 5
		for seg := f.memAcct.FirstSegment(); seg.Ok(); seg = seg.NextSegment() {
			seg.ValuePtr().commitSeq = 5
		}
		f.mu.Unlock()

		// 1=entry, 2=after haveWaste, 3=fr1 (wasCommitted && !Exclude), 4=fr2 fails.
		ctx := newCountdownContext(4, context.DeadlineExceeded)
		if err := f.SaveTo(ctx, io.Discard, &SaveOpts{ExcludeCommittedZeroPages: false}); !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("SaveTo() = %v, want %v (calls=%d)", err, context.DeadlineExceeded, ctx.calls)
		}
		assertMemAcctInvariants(t, f)

		var checkpoint bytes.Buffer
		if err := f.SaveTo(context.Background(), &checkpoint, &SaveOpts{}); err != nil {
			t.Fatalf("subsequent SaveTo: %v", err)
		}
		restored := newSaveTestMemoryFile(t, "", false /* diskBacked */)
		if err := restored.LoadFrom(context.Background(), &checkpoint, &LoadOpts{}); err != nil {
			t.Fatalf("LoadFrom: %v", err)
		}
		t.Cleanup(func() {
			restored.DecRef(fr1)
			restored.DecRef(fr2)
		})
		for _, fr := range []memmap.FileRange{fr1, fr2} {
			restored.forEachMappingSlice(fr, func(bs []byte) {
				if !bytes.Equal(bs, bytes.Repeat([]byte{0x44}, len(bs))) {
					t.Errorf("restored contents for %v differ", fr)
				}
			})
		}
	})

	t.Run("non_hugepage_aligned_decommit_flush_on_abort", func(t *testing.T) {
		// Disable SEEK_DATA so scanRange actually scans fr1's zero pages and
		// buffers the trailing 3 pages in decommitPendingFR before fr2 aborts.
		f := newSaveTestMemoryFileWithOpts(t, "", MemoryFileOpts{
			DisableSeekData: true,
		})
		pageSize := uint64(hostarch.PageSize)
		// Segment 1 has 3 uncommitted zero pages past saveCancelScanBytes so
		// decommitPendingFR is non-empty when segment 2 aborts.
		fr1, err := f.Allocate(saveCancelScanBytes+3*pageSize, AllocOpts{Mode: AllocateUncommitted})
		if err != nil {
			t.Fatalf("Allocate fr1: %v", err)
		}
		t.Cleanup(func() { f.DecRef(fr1) })
		frGap, err := f.Allocate(pageSize, AllocOpts{Mode: AllocateUncommitted})
		if err != nil {
			t.Fatalf("Allocate frGap: %v", err)
		}
		fr2, err := f.Allocate(2*pageSize, AllocOpts{Mode: AllocateUncommitted})
		if err != nil {
			t.Fatalf("Allocate fr2: %v", err)
		}
		t.Cleanup(func() { f.DecRef(fr2) })
		f.DecRef(frGap)
		waitForWasteRelease(t, f)
		pwritePage(t, f, fr2, 0, 0x88)

		// 1=entry, 2=after haveWaste, 3=fr1 block 0, 4=fr1 block 1 (3 zero
		// pages), 5=fr2 block 0 fails.
		ctx := newCountdownContext(5, context.DeadlineExceeded)
		if err := f.SaveTo(ctx, io.Discard, &SaveOpts{}); !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("SaveTo() = %v, want %v (calls=%d)", err, context.DeadlineExceeded, ctx.calls)
		}
		if ctx.calls != 5 {
			t.Errorf("ctx.calls = %d, want 5", ctx.calls)
		}
		// Verify the 3 trailing zero pages in fr1 were decommitted on abort
		// (SEEK_DATA at fr1.Start+saveCancelScanBytes skips past them to fr2).
		tailStart := int64(fr1.Start + saveCancelScanBytes)
		nextData, err := unix.Seek(f.FD(), tailStart, unix.SEEK_DATA)
		if err != nil {
			t.Fatalf("Seek(SEEK_DATA): %v", err)
		}
		if uint64(nextData) < fr2.Start {
			t.Errorf("SEEK_DATA from %d = %d (< fr2.Start %d), want trailing zero pages decommitted", tailStart, nextData, fr2.Start)
		}
		assertMemAcctInvariants(t, f)
	})
}

type trackingAsyncWriter struct {
	stateio.AsyncWriter
	finalizeCalled atomic.Bool
	closeCalled    atomic.Bool
	needRegister   bool
	registerCalls  atomic.Int32
	waitBlock      chan struct{}
	waitEntered    chan struct{}
	waitOnce       atomic.Bool
}

func (w *trackingAsyncWriter) NeedRegisterSourceFD() bool {
	return w.needRegister
}

func (w *trackingAsyncWriter) RegisterSourceFD(fd int32, size uint64, settings []stateio.ClientFileRangeSetting) (stateio.SourceFile, error) {
	w.registerCalls.Add(1)
	return nil, nil
}

func (w *trackingAsyncWriter) Wait(cs []stateio.Completion, minCompletions int) ([]stateio.Completion, error) {
	if w.waitBlock != nil && w.waitOnce.CompareAndSwap(false, true) {
		close(w.waitEntered)
		<-w.waitBlock
	}
	return w.AsyncWriter.Wait(cs, minCompletions)
}

func (w *trackingAsyncWriter) Finalize() error {
	w.finalizeCalled.Store(true)
	return w.AsyncWriter.Finalize()
}

func (w *trackingAsyncWriter) Close() error {
	w.closeCalled.Store(true)
	return w.AsyncWriter.Close()
}

func TestAsyncPagesFileSaveAbort(t *testing.T) {
	t.Run("pass1_abort_skips_finalize_and_subsequent_save_succeeds", func(t *testing.T) {
		const numBlocks = 3
		allocSize := uint64(numBlocks) * uint64(saveCancelScanBytes)
		pagesPerBlock := int(uint64(saveCancelScanBytes) / uint64(hostarch.PageSize))

		f := newSaveTestMemoryFileWithOpts(t, "", MemoryFileOpts{
			DisableSeekData: true,
		})
		fr, err := f.Allocate(allocSize, AllocOpts{Mode: AllocateUncommitted})
		if err != nil {
			t.Fatalf("Allocate: %v", err)
		}
		t.Cleanup(func() { f.DecRef(fr) })

		// Leave one zero page in the middle of block 0 so the leading non-zero
		// run is already queued via asyncWritePages while the trailing non-zero
		// run sits in updatePendingFR when block 1 aborts.
		want := make([]byte, allocSize)
		nonZero := bytes.Repeat([]byte{0x66}, int(hostarch.PageSize))
		for p := 0; p < pagesPerBlock; p++ {
			if p == 16 {
				continue
			}
			off := int64(fr.Start) + int64(p*int(hostarch.PageSize))
			if _, err := unix.Pwrite(f.FD(), nonZero, off); err != nil {
				t.Fatalf("Pwrite page %d: %v", p, err)
			}
			copy(want[p*int(hostarch.PageSize):(p+1)*int(hostarch.PageSize)], nonZero)
		}
		tailPage := 2*pagesPerBlock + 1
		pwritePage(t, f, fr, tailPage, 0x99)
		want[tailPage*int(hostarch.PageSize)+17] = 0x99

		var pages bytes.Buffer
		aw := &trackingAsyncWriter{
			AsyncWriter: stateio.NewIOWriter(&pages, uint64(hostarch.PageSize), 1 /* maxRanges */, 2 /* maxParallel */),
		}
		doneCh := make(chan error, 1)
		apfs, err := StartAsyncPagesFileSave(aw, func(err error) { doneCh <- err })
		if err != nil {
			t.Fatalf("StartAsyncPagesFileSave: %v", err)
		}

		// 1=entry, 2=after haveWaste, 3=block 0, 4=block 1 aborts.
		ctx := newCountdownContext(4, context.DeadlineExceeded)
		var abortedMeta bytes.Buffer
		saveErr := f.SaveTo(ctx, &abortedMeta, &SaveOpts{PagesFile: apfs})
		if !errors.Is(saveErr, context.DeadlineExceeded) {
			t.Fatalf("SaveTo() = %v, want %v", saveErr, context.DeadlineExceeded)
		}
		if ctx.calls != 4 {
			t.Errorf("ctx.calls = %d, want 4", ctx.calls)
		}
		wantCommitted := uint64(pagesPerBlock-1) * uint64(hostarch.PageSize)
		if f.knownCommittedBytes != wantCommitted {
			t.Errorf("knownCommittedBytes after block-1 abort = %d, want %d", f.knownCommittedBytes, wantCommitted)
		}
		apfs.Abort(saveErr)
		// Repeated Abort calls must preserve the first error.
		apfs.Abort(errors.New("second"))
		if asyncErr := <-doneCh; !errors.Is(asyncErr, context.DeadlineExceeded) {
			t.Fatalf("AsyncPagesFileSave doneCallback = %v, want %v", asyncErr, context.DeadlineExceeded)
		}
		if aw.finalizeCalled.Load() {
			t.Error("Finalize() was called on aborted AsyncPagesFileSave")
		}
		if !aw.closeCalled.Load() {
			t.Error("Close() was not called on aborted AsyncPagesFileSave")
		}
		assertMemAcctInvariants(t, f)

		// Subsequent full async save + restore must succeed with identical contents.
		metadata, fullPages := saveTestPageFiles(t, f, false /* exclude */)
		restored := newSaveTestMemoryFile(t, "", false /* diskBacked */)
		loadDone := make(chan error, 1)
		apfl, err := StartAsyncPagesFileLoad(
			stateio.NewIOReader(bytes.NewReader(fullPages), uint64(hostarch.PageSize), 1 /* maxRanges */, 2 /* maxParallel */),
			func(err error) { loadDone <- err },
			nil,
			AsyncPagesFileLoadOpts{},
		)
		if err != nil {
			t.Fatalf("StartAsyncPagesFileLoad: %v", err)
		}
		loadErr := restored.LoadFrom(context.Background(), bytes.NewReader(metadata), &LoadOpts{PagesFile: apfl})
		apfl.MemoryFilesDone()
		asyncErr := <-loadDone
		if loadErr != nil {
			t.Fatalf("LoadFrom: %v", loadErr)
		}
		if asyncErr != nil {
			t.Fatalf("async load: %v", asyncErr)
		}
		t.Cleanup(func() { restored.DecRef(fr) })
		got := make([]byte, 0, allocSize)
		restored.forEachMappingSlice(fr, func(bs []byte) {
			got = append(got, bs...)
		})
		if !bytes.Equal(got, want) {
			t.Error("restored contents differ after aborted async SaveTo")
		}
	})

	t.Run("abort_while_inflight_skips_finalize", func(t *testing.T) {
		f := newSaveTestMemoryFile(t, "", false /* diskBacked */)
		fr := allocateSaveTestPages(t, f)
		for p := 0; p < 8; p++ {
			pwritePage(t, f, fr, p, byte(p+1))
		}

		var pages bytes.Buffer
		aw := &trackingAsyncWriter{
			AsyncWriter: stateio.NewIOWriter(&pages, uint64(hostarch.PageSize), 1 /* maxRanges */, 1 /* maxParallel */),
			waitBlock:   make(chan struct{}),
			waitEntered: make(chan struct{}),
		}
		doneCh := make(chan error, 1)
		apfs, err := StartAsyncPagesFileSave(aw, func(err error) { doneCh <- err })
		if err != nil {
			t.Fatalf("StartAsyncPagesFileSave: %v", err)
		}

		var meta bytes.Buffer
		if err := f.SaveTo(context.Background(), &meta, &SaveOpts{PagesFile: apfs}); err != nil {
			t.Fatalf("SaveTo: %v", err)
		}
		apfs.MemoryFilesDone()
		<-aw.waitEntered
		apfs.Abort(context.DeadlineExceeded)
		close(aw.waitBlock)

		if asyncErr := <-doneCh; !errors.Is(asyncErr, context.DeadlineExceeded) {
			t.Fatalf("AsyncPagesFileSave doneCallback = %v, want %v", asyncErr, context.DeadlineExceeded)
		}
		if aw.finalizeCalled.Load() {
			t.Error("Finalize() was called after Abort while inflight")
		}
		if !aw.closeCalled.Load() {
			t.Error("Close() was not called after Abort while inflight")
		}
	})

	t.Run("abort_before_any_pages_and_register_after_close", func(t *testing.T) {
		var pages bytes.Buffer
		aw := &trackingAsyncWriter{
			AsyncWriter:  stateio.NewIOWriter(&pages, uint64(hostarch.PageSize), 1 /* maxRanges */, 1 /* maxParallel */),
			needRegister: true,
		}
		doneCh := make(chan error, 1)
		apfs, err := StartAsyncPagesFileSave(aw, func(err error) { doneCh <- err })
		if err != nil {
			t.Fatalf("StartAsyncPagesFileSave: %v", err)
		}
		// Abort(nil) must default to context.Canceled before any pages arrive.
		apfs.Abort(nil)
		if asyncErr := <-doneCh; !errors.Is(asyncErr, context.Canceled) {
			t.Fatalf("AsyncPagesFileSave doneCallback = %v, want %v", asyncErr, context.Canceled)
		}
		if aw.finalizeCalled.Load() {
			t.Error("Finalize() was called after early Abort")
		}
		if !aw.closeCalled.Load() {
			t.Error("Close() was not called after early Abort")
		}

		// SaveTo after aw.Close must fail in registerSourceFD without calling
		// aw.RegisterSourceFD on the closed AsyncWriter.
		f := newSaveTestMemoryFile(t, "", false /* diskBacked */)
		if err := f.SaveTo(context.Background(), io.Discard, &SaveOpts{PagesFile: apfs}); !errors.Is(err, context.Canceled) {
			t.Fatalf("SaveTo() on aborted apfs = %v, want %v", err, context.Canceled)
		}
		if got := aw.registerCalls.Load(); got != 0 {
			t.Errorf("RegisterSourceFD called %d times after Close, want 0", got)
		}
	})
}

type cancelAfterLargeWrite struct {
	cancel    context.CancelFunc
	minBytes  int
	canceled  bool
	bytesSeen int
}

func (w *cancelAfterLargeWrite) Write(p []byte) (int, error) {
	w.bytesSeen += len(p)
	if !w.canceled && len(p) >= w.minBytes {
		w.canceled = true
		w.cancel()
	}
	return len(p), nil
}

func TestSaveToCanceledDuringPass2(t *testing.T) {
	segSize := uint64(saveCancelScanBytes)
	pagesPerSeg := int(segSize / uint64(hostarch.PageSize))

	t.Run("cancel_between_segments", func(t *testing.T) {
		f := newSaveTestMemoryFile(t, "", false /* diskBacked */)
		// Create two distinct committed segments separated by a released gap.
		fr1, err := f.Allocate(segSize, AllocOpts{Mode: AllocateUncommitted})
		if err != nil {
			t.Fatalf("Allocate fr1: %v", err)
		}
		t.Cleanup(func() { f.DecRef(fr1) })
		frGap, err := f.Allocate(uint64(hostarch.PageSize), AllocOpts{Mode: AllocateUncommitted})
		if err != nil {
			t.Fatalf("Allocate frGap: %v", err)
		}
		fr2, err := f.Allocate(segSize, AllocOpts{Mode: AllocateUncommitted})
		if err != nil {
			t.Fatalf("Allocate fr2: %v", err)
		}
		t.Cleanup(func() { f.DecRef(fr2) })
		f.DecRef(frGap)

		nonZero := bytes.Repeat([]byte{0x5a}, int(hostarch.PageSize))
		for _, fr := range []memmap.FileRange{fr1, fr2} {
			for p := 0; p < pagesPerSeg; p++ {
				off := int64(fr.Start) + int64(p*int(hostarch.PageSize))
				if _, err := unix.Pwrite(f.FD(), nonZero, off); err != nil {
					t.Fatalf("Pwrite page %d: %v", p, err)
				}
			}
		}

		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		w := &cancelAfterLargeWrite{
			cancel:   cancel,
			minBytes: int(segSize),
		}
		if err := f.SaveTo(ctx, w, &SaveOpts{}); !errors.Is(err, context.Canceled) {
			t.Fatalf("SaveTo() = %v, want %v", err, context.Canceled)
		}
		if !w.canceled {
			t.Fatal("writer never saw a segment pass-2 write")
		}
		if uint64(w.bytesSeen) >= 2*segSize {
			t.Errorf("SaveTo wrote %d bytes before aborting, want < %d", w.bytesSeen, 2*segSize)
		}
		assertMemAcctInvariants(t, f)

		// Subsequent full SaveTo + LoadFrom with a cancelable (non-canceled)
		// context must succeed with identical contents.
		okCtx, okCancel := context.WithCancel(context.Background())
		defer okCancel()
		var checkpoint bytes.Buffer
		if err := f.SaveTo(okCtx, &checkpoint, &SaveOpts{}); err != nil {
			t.Fatalf("subsequent SaveTo() = %v, want nil", err)
		}
		restored := newSaveTestMemoryFile(t, "", false /* diskBacked */)
		if err := restored.LoadFrom(context.Background(), &checkpoint, &LoadOpts{}); err != nil {
			t.Fatalf("LoadFrom() = %v, want nil", err)
		}
		t.Cleanup(func() {
			restored.DecRef(fr1)
			restored.DecRef(fr2)
		})
		wantSeg := bytes.Repeat([]byte{0x5a}, int(segSize))
		for _, fr := range []memmap.FileRange{fr1, fr2} {
			got := make([]byte, 0, segSize)
			restored.forEachMappingSlice(fr, func(bs []byte) {
				got = append(got, bs...)
			})
			if !bytes.Equal(got, wantSeg) {
				t.Errorf("restored contents for %v differ after mid-pass-2 SaveTo abort", fr)
			}
		}
	})
}
