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

package control

import (
	"bytes"
	goContext "context"
	"encoding/json"
	"errors"
	"io"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"gvisor.dev/gvisor/pkg/context"
	"gvisor.dev/gvisor/pkg/hostarch"
	"gvisor.dev/gvisor/pkg/sentry/control/controlapi"
	"gvisor.dev/gvisor/pkg/sentry/fsimpl/host"
	"gvisor.dev/gvisor/pkg/sentry/fsimpl/testutil"
	"gvisor.dev/gvisor/pkg/sentry/kernel"
	"gvisor.dev/gvisor/pkg/sentry/kernel/auth"
	"gvisor.dev/gvisor/pkg/sentry/pgalloc"
	"gvisor.dev/gvisor/pkg/sentry/state"
	"gvisor.dev/gvisor/pkg/sentry/state/stateio"
	"gvisor.dev/gvisor/pkg/sentry/vfs"
	"gvisor.dev/gvisor/pkg/sentry/watchdog"
	pkgstate "gvisor.dev/gvisor/pkg/state"
	"gvisor.dev/gvisor/pkg/state/statefile"
	"gvisor.dev/gvisor/pkg/state/wire"
	"gvisor.dev/gvisor/pkg/urpc"
)

func TestSaveGraphEngineOverride(t *testing.T) {
	prevEngine := pkgstate.GraphEngineEnabled()
	defer pkgstate.EnableGraphEngine(prevEngine)

	for _, tc := range []struct {
		name           string
		processDefault bool
		override       bool
	}{
		{
			name:           "override_wire_with_graph",
			processDefault: false,
			override:       true,
		},
		{
			name:           "override_graph_with_wire",
			processDefault: true,
			override:       false,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			pkgstate.EnableGraphEngine(tc.processDefault)
			defer pkgstate.EnableGraphEngine(prevEngine)

			k, err := testutil.Boot()
			if err != nil {
				t.Fatalf("testutil.Boot() failed: %v", err)
			}
			defer k.Timekeeper().Destroy()
			k.GlobalInit().Release(k.SupervisorContext())
			k.TestOnlySetGlobalInit(nil)
			w := watchdog.New(k, watchdog.Opts{TaskTimeout: time.Minute})
			defer w.Stop()

			statePath := filepath.Join(t.TempDir(), "checkpoint.img")
			outFile, err := os.Create(statePath)
			if err != nil {
				t.Fatalf("os.Create(%s) failed: %v", statePath, err)
			}
			defer outFile.Close()

			override := tc.override
			opts := &controlapi.SaveOpts{
				FilePayload: urpc.FilePayload{
					Files: []*os.File{outFile},
				},
				Metadata:    statefile.CompressionLevelFlateBestSpeed.ToMetadata(),
				Resume:      true,
				GraphEngine: &override,
			}

			saveOpts, err := ConvertToStateSaveOpts(opts)
			if err != nil {
				t.Fatalf("ConvertToStateSaveOpts() failed: %v", err)
			}
			defer saveOpts.Close()
			if err := Save(k, w, saveOpts, &opts.ExecOpts); err != nil {
				t.Fatalf("Save() failed: %v", err)
			}
			if err := PostResume(k, nil /* timeline */); err != nil {
				t.Fatalf("PostResume() failed: %v", err)
			}

			if got := pkgstate.GraphEngineEnabled(); got != tc.processDefault {
				t.Errorf("GraphEngineEnabled() after Save = %v, want preserved process default %v", got, tc.processDefault)
			}

			inFile, err := os.Open(statePath)
			if err != nil {
				t.Fatalf("os.Open(%s) failed: %v", statePath, err)
			}
			defer inFile.Close()
			rc, _, err := statefile.NewReader(inFile, nil)
			if err != nil {
				t.Fatalf("statefile.NewReader failed: %v", err)
			}
			defer rc.Close()

			hdr, err := pkgstate.ReadHeaderMode(&wire.Reader{Reader: rc})
			if err != nil {
				t.Fatalf("ReadHeaderMode failed: %v", err)
			}
			if !hdr.Object || hdr.Graph != tc.override {
				t.Errorf("saved header = %+v, want Object=true Graph=%v", hdr, tc.override)
			}
		})
	}
}

type errWriter struct {
	err error
}

func (w errWriter) Write([]byte) (int, error) {
	return 0, w.err
}

func bootSaveTestKernel(t *testing.T) (*kernel.Kernel, *watchdog.Watchdog) {
	t.Helper()
	k, err := testutil.Boot()
	if err != nil {
		t.Fatalf("testutil.Boot() failed: %v", err)
	}
	ctx := k.SupervisorContext()
	hostFS, err := host.NewFilesystem(k.VFS())
	if err != nil {
		t.Fatalf("host.NewFilesystem() failed: %v", err)
	}
	k.SetHostMount(k.VFS().NewDisconnectedMount(hostFS, nil, &vfs.MountOptions{}))
	hostFS.DecRef(ctx)
	t.Cleanup(k.Release)
	k.GlobalInit().Release(ctx)
	k.TestOnlySetGlobalInit(nil)
	w := watchdog.New(k, watchdog.Opts{TaskTimeout: time.Minute})
	t.Cleanup(w.Stop)
	return k, w
}

func TestSaveResumeFailureDoesNotSetSaveStatus(t *testing.T) {
	k, w := bootSaveTestKernel(t)

	resumeOpts := &state.SaveOpts{
		Destination: errWriter{err: io.ErrClosedPipe},
		Resume:      true,
	}
	if err := Save(k, w, resumeOpts, &controlapi.SaveRestoreExecOpts{}); !errors.Is(err, io.ErrClosedPipe) {
		t.Fatalf("Save(Resume=true) = %v, want %v", err, io.ErrClosedPipe)
	}
	if k.TaskSet().IsExiting() {
		t.Error("TaskSet().IsExiting() = true after failed resuming save, want false")
	}
	if saved, autosaved, saveErr := k.SaveStatus(); saved || autosaved || saveErr != nil {
		t.Fatalf("SaveStatus() after failed resuming save = (%v, %v, %v), want (false, false, nil)", saved, autosaved, saveErr)
	}

	exitOpts := &state.SaveOpts{
		Destination: io.Discard,
		Resume:      false,
	}
	if err := Save(k, w, exitOpts, &controlapi.SaveRestoreExecOpts{}); err != nil {
		t.Fatalf("Save(Resume=false) = %v, want nil", err)
	}
	if !k.TaskSet().IsExiting() {
		t.Error("TaskSet().IsExiting() = false after non-resuming save, want true")
	}
	if saved, autosaved, saveErr := k.SaveStatus(); !saved || autosaved || saveErr != nil {
		t.Fatalf("SaveStatus() after non-resuming save = (%v, %v, %v), want (true, false, nil)", saved, autosaved, saveErr)
	}
}

func TestSaveResumeSuccessDoesNotMaskExitSaveError(t *testing.T) {
	k, w := bootSaveTestKernel(t)

	resumeOpts := &state.SaveOpts{
		Destination: io.Discard,
		Resume:      true,
	}
	if err := Save(k, w, resumeOpts, &controlapi.SaveRestoreExecOpts{}); err != nil {
		t.Fatalf("Save(Resume=true) = %v, want nil", err)
	}
	if k.TaskSet().IsExiting() {
		t.Error("TaskSet().IsExiting() = true after resuming save, want false")
	}
	if saved, autosaved, saveErr := k.SaveStatus(); saved || autosaved || saveErr != nil {
		t.Fatalf("SaveStatus() after resuming save = (%v, %v, %v), want (false, false, nil)", saved, autosaved, saveErr)
	}

	exitOpts := &state.SaveOpts{
		Destination: errWriter{err: io.ErrClosedPipe},
		Resume:      false,
	}
	if err := Save(k, w, exitOpts, &controlapi.SaveRestoreExecOpts{}); !errors.Is(err, io.ErrClosedPipe) {
		t.Fatalf("Save(Resume=false) = %v, want %v", err, io.ErrClosedPipe)
	}
	if !k.TaskSet().IsExiting() {
		t.Error("TaskSet().IsExiting() = false after failed non-resuming save, want true")
	}
	if saved, autosaved, saveErr := k.SaveStatus(); saved || autosaved || !errors.Is(saveErr, io.ErrClosedPipe) {
		t.Fatalf("SaveStatus() after failed non-resuming save = (%v, %v, %v), want (false, false, %v)", saved, autosaved, saveErr, io.ErrClosedPipe)
	}
}

func TestSaveResumeAutosaveDoesNotSetSaveStatus(t *testing.T) {
	k, w := bootSaveTestKernel(t)

	resumeAutosaveOpts := &state.SaveOpts{
		Destination: io.Discard,
		Resume:      true,
		Autosave:    true,
	}
	if err := Save(k, w, resumeAutosaveOpts, &controlapi.SaveRestoreExecOpts{}); err != nil {
		t.Fatalf("Save(Resume=true, Autosave=true) = %v, want nil", err)
	}
	if k.TaskSet().IsExiting() {
		t.Error("TaskSet().IsExiting() = true after resuming autosave, want false")
	}
	if saved, autosaved, saveErr := k.SaveStatus(); saved || autosaved || saveErr != nil {
		t.Fatalf("SaveStatus() after resuming autosave = (%v, %v, %v), want (false, false, nil)", saved, autosaved, saveErr)
	}
}

func TestSaveNonResumeAutosaveSetsAutosaveStatus(t *testing.T) {
	k, w := bootSaveTestKernel(t)

	autosaveOpts := &state.SaveOpts{
		Destination: io.Discard,
		Resume:      false,
		Autosave:    true,
	}
	if err := Save(k, w, autosaveOpts, &controlapi.SaveRestoreExecOpts{}); err != nil {
		t.Fatalf("Save(Resume=false, Autosave=true) = %v, want nil", err)
	}
	if !k.TaskSet().IsExiting() {
		t.Error("TaskSet().IsExiting() = false after exiting autosave, want true")
	}
	if saved, autosaved, saveErr := k.SaveStatus(); !saved || !autosaved || saveErr != nil {
		t.Fatalf("SaveStatus() after exiting autosave = (%v, %v, %v), want (true, true, nil)", saved, autosaved, saveErr)
	}
}

func TestConvertToStateSaveOptsTimeout(t *testing.T) {
	outFile, err := os.CreateTemp(t.TempDir(), "state")
	if err != nil {
		t.Fatalf("os.CreateTemp: %v", err)
	}
	defer outFile.Close()

	t.Run("negative_rejected", func(t *testing.T) {
		opts := &controlapi.SaveOpts{
			FilePayload: urpc.FilePayload{Files: []*os.File{outFile}},
			Timeout:     -time.Second,
		}
		if _, err := ConvertToStateSaveOpts(opts); err == nil {
			t.Fatal("ConvertToStateSaveOpts(negative timeout) = nil, want error")
		}
	})

	t.Run("positive_forwarded", func(t *testing.T) {
		opts := &controlapi.SaveOpts{
			FilePayload: urpc.FilePayload{Files: []*os.File{outFile}},
			Timeout:     30 * time.Second,
		}
		saveOpts, err := ConvertToStateSaveOpts(opts)
		if err != nil {
			t.Fatalf("ConvertToStateSaveOpts: %v", err)
		}
		defer saveOpts.Close()
		if saveOpts.Timeout != 30*time.Second {
			t.Errorf("saveOpts.Timeout = %v, want %v", saveOpts.Timeout, 30*time.Second)
		}
	})

	t.Run("json_omitempty", func(t *testing.T) {
		zeroBytes, err := json.Marshal(controlapi.SaveOpts{})
		if err != nil {
			t.Fatalf("json.Marshal(zero): %v", err)
		}
		if strings.Contains(string(zeroBytes), `"timeout"`) {
			t.Errorf("zero SaveOpts marshaled timeout field: %s", zeroBytes)
		}
		withTimeout := controlapi.SaveOpts{Timeout: 5 * time.Second}
		raw, err := json.Marshal(withTimeout)
		if err != nil {
			t.Fatalf("json.Marshal(withTimeout): %v", err)
		}
		var decoded controlapi.SaveOpts
		if err := json.Unmarshal(raw, &decoded); err != nil {
			t.Fatalf("json.Unmarshal: %v", err)
		}
		if decoded.Timeout != 5*time.Second {
			t.Errorf("decoded.Timeout = %v, want %v", decoded.Timeout, 5*time.Second)
		}
	})
}

func TestSaveTimeout(t *testing.T) {
	k, w := bootSaveTestKernel(t)

	// Negative timeout fails in control.Save before preSave (verified via
	// invalid ExecOpts.Argv) and aborts BufWriter without calling Finalize.
	var negOut bytes.Buffer
	negAW := &trackingAsyncWriter{
		AsyncWriter: stateio.NewIOWriter(&negOut, 4096, 1 /* maxRanges */, 2 /* maxParallel */),
	}
	negBW, err := stateio.NewBufWriter(negAW, 8192)
	if err != nil {
		t.Fatalf("NewBufWriter: %v", err)
	}
	negOpts := &state.SaveOpts{
		Destination: negBW,
		Resume:      true,
		Timeout:     -time.Millisecond,
	}
	if err := Save(k, w, negOpts, &controlapi.SaveRestoreExecOpts{Argv: "/nonexistent/save_restore_exec"}); err == nil {
		t.Fatal("Save(Timeout=-1ms) = nil, want error")
	}
	if err := negOpts.Close(); err != nil {
		t.Fatalf("negOpts.Close(): %v", err)
	}
	if negAW.finalizeCalled.Load() {
		t.Error("Finalize() was called on BufWriter after control.Save negative timeout")
	}
	if !negAW.closeCalled.Load() {
		t.Error("Close() was not called on BufWriter after control.Save negative timeout")
	}

	// Direct state.SaveOpts.Save with negative timeout also rejects and aborts
	// BufWriter without calling Finalize.
	var directOut bytes.Buffer
	directAW := &trackingAsyncWriter{
		AsyncWriter: stateio.NewIOWriter(&directOut, 4096, 1 /* maxRanges */, 2 /* maxParallel */),
	}
	directBW, err := stateio.NewBufWriter(directAW, 8192)
	if err != nil {
		t.Fatalf("NewBufWriter: %v", err)
	}
	directNegOpts := &state.SaveOpts{
		Destination: directBW,
		Resume:      true,
		Timeout:     -time.Millisecond,
	}
	if err := directNegOpts.Save(k.SupervisorContext(), k, w); err == nil {
		t.Fatal("direct SaveOpts.Save(Timeout=-1ms) = nil, want error")
	}
	if err := directNegOpts.Close(); err != nil {
		t.Fatalf("directNegOpts.Close(): %v", err)
	}
	if directAW.finalizeCalled.Load() {
		t.Error("Finalize() was called on BufWriter after direct SaveOpts.Save negative timeout")
	}
	if !directAW.closeCalled.Load() {
		t.Error("Close() was not called on BufWriter after direct SaveOpts.Save negative timeout")
	}

	// Tiny positive timeout expires with DeadlineExceeded and leaves the kernel
	// healthy for a subsequent save.
	tinyOpts := &state.SaveOpts{
		Destination: io.Discard,
		Resume:      true,
		Timeout:     time.Nanosecond,
	}
	if err := Save(k, w, tinyOpts, &controlapi.SaveRestoreExecOpts{}); !errors.Is(err, goContext.DeadlineExceeded) {
		t.Fatalf("Save(Timeout=1ns) = %v, want %v", err, goContext.DeadlineExceeded)
	}

	okOpts := &state.SaveOpts{
		Destination: io.Discard,
		Resume:      true,
	}
	if err := Save(k, w, okOpts, &controlapi.SaveRestoreExecOpts{}); err != nil {
		t.Fatalf("subsequent Save() after timeout = %v, want nil", err)
	}
}

type trackingAsyncWriter struct {
	stateio.AsyncWriter
	finalizeCalled atomic.Bool
	closeCalled    atomic.Bool
}

func (w *trackingAsyncWriter) Finalize() error {
	w.finalizeCalled.Store(true)
	return w.AsyncWriter.Finalize()
}

func (w *trackingAsyncWriter) Close() error {
	w.closeCalled.Store(true)
	return w.AsyncWriter.Close()
}

type cancelAfterBytesWriter struct {
	threshold        int
	cancel           func()
	yieldAfterCancel bool
	written          int
	canceled         bool
}

func (w *cancelAfterBytesWriter) Write(p []byte) (int, error) {
	w.written += len(p)
	if !w.canceled && w.written >= w.threshold {
		w.canceled = true
		w.cancel()
	} else if w.canceled && w.yieldAfterCancel {
		// Allow asynchronous context.AfterFunc callbacks to run before
		// remaining in-memory chunks drain under single-CPU scheduling.
		time.Sleep(5 * time.Millisecond)
	}
	return len(p), nil
}

type saveHookFSType struct{}

func (saveHookFSType) Name() string            { return "save_hook_test" }
func (saveHookFSType) Release(context.Context) {}
func (saveHookFSType) GetFilesystem(context.Context, *vfs.VirtualFilesystem, *auth.Credentials, string, vfs.GetFilesystemOptions) (*vfs.Filesystem, *vfs.Dentry, error) {
	return nil, nil, nil
}

type saveHookFS struct {
	vfs.FilesystemImpl
	vfsfs vfs.Filesystem

	prepareSaveSawDeadline  bool
	beforeResumeCalled      bool
	beforeResumeCtxErr      error
	beforeResumeHasDeadline bool
}

func (fs *saveHookFS) Release(context.Context) {}

func (fs *saveHookFS) PrepareSave(ctx context.Context, _ vfs.PrepareSaveOptions) error {
	_, fs.prepareSaveSawDeadline = ctx.Deadline()
	<-ctx.Done()
	return nil
}

func (fs *saveHookFS) BeforeResume(ctx context.Context) {
	fs.beforeResumeCalled = true
	fs.beforeResumeCtxErr = ctx.Err()
	_, fs.beforeResumeHasDeadline = ctx.Deadline()
}

func (fs *saveHookFS) CompleteRestore(context.Context, vfs.CompleteRestoreOptions) error {
	return nil
}

func allocateKernelPages(t *testing.T, k *kernel.Kernel, size uint64) {
	t.Helper()
	mf := k.MemoryFile()
	fr, err := mf.Allocate(size, pgalloc.AllocOpts{Mode: pgalloc.AllocateUncommitted})
	if err != nil {
		t.Fatalf("MemoryFile.Allocate(%d): %v", size, err)
	}
	t.Cleanup(func() { mf.DecRef(fr) })
	nonZero := bytes.Repeat([]byte{0xab}, int(hostarch.PageSize))
	for off := fr.Start; off < fr.End; off += uint64(hostarch.PageSize) {
		if _, err := mf.File().WriteAt(nonZero, int64(off)); err != nil {
			t.Fatalf("WriteAt(%d): %v", off, err)
		}
	}
}

func TestSaveMidSaveTimeoutAndBeforeResume(t *testing.T) {
	t.Run("before_resume_gets_unexpired_ctx_after_prepare_save_timeout", func(t *testing.T) {
		k, w := bootSaveTestKernel(t)
		fs := &saveHookFS{}
		fs.vfsfs.Init(k.VFS(), saveHookFSType{}, fs)
		t.Cleanup(func() { fs.vfsfs.DecRef(k.SupervisorContext()) })

		var out bytes.Buffer
		aw := &trackingAsyncWriter{
			AsyncWriter: stateio.NewIOWriter(&out, 4096, 1 /* maxRanges */, 2 /* maxParallel */),
		}
		bw, err := stateio.NewBufWriter(aw, 8192)
		if err != nil {
			t.Fatalf("NewBufWriter: %v", err)
		}

		opts := &state.SaveOpts{
			Destination: bw,
			Resume:      true,
			Timeout:     250 * time.Millisecond,
		}
		defer opts.Close()
		if err := Save(k, w, opts, &controlapi.SaveRestoreExecOpts{}); !errors.Is(err, goContext.DeadlineExceeded) {
			t.Fatalf("Save() = %v, want %v", err, goContext.DeadlineExceeded)
		}
		if err := opts.Close(); err != nil {
			t.Fatalf("opts.Close(): %v", err)
		}
		if !fs.prepareSaveSawDeadline {
			t.Error("PrepareSave did not receive a context with deadline")
		}
		if !fs.beforeResumeCalled {
			t.Fatal("BeforeResume was not called after timed-out resuming save")
		}
		if fs.beforeResumeCtxErr != nil {
			t.Errorf("BeforeResume received ctx.Err() = %v, want nil", fs.beforeResumeCtxErr)
		}
		if fs.beforeResumeHasDeadline {
			t.Error("BeforeResume received a context with deadline, want un-expired parent context")
		}
		if aw.finalizeCalled.Load() {
			t.Error("Finalize() was called on BufWriter after mid-save timeout")
		}
		if !aw.closeCalled.Load() {
			t.Error("Close() was not called on BufWriter after mid-save timeout")
		}
		if k.TaskSet().IsExiting() {
			t.Error("TaskSet().IsExiting() = true after timed-out resuming save, want false")
		}
		if saved, autosaved, saveErr := k.SaveStatus(); saved || autosaved || saveErr != nil {
			t.Fatalf("SaveStatus() = (%v, %v, %v), want (false, false, nil)", saved, autosaved, saveErr)
		}
	})

	t.Run("mid_save_writer_timeout_resume_true", func(t *testing.T) {
		k, w := bootSaveTestKernel(t)
		allocateKernelPages(t, k, 4<<20)

		ctx, cancel := context.WithDeadline(k.SupervisorContext(), time.Now().Add(time.Hour))
		defer cancel()
		canceling := &cancelAfterBytesWriter{
			threshold: 1 << 20,
			cancel:    cancel,
		}
		aw := &trackingAsyncWriter{
			AsyncWriter: stateio.NewIOWriter(canceling, 64<<10, 1 /* maxRanges */, 2 /* maxParallel */),
		}
		bw, err := stateio.NewBufWriter(aw, 256<<10)
		if err != nil {
			t.Fatalf("NewBufWriter: %v", err)
		}

		opts := &state.SaveOpts{
			Destination: bw,
			Resume:      true,
		}
		defer opts.Close()
		if err := opts.Save(ctx, k, w); !errors.Is(err, goContext.Canceled) {
			t.Fatalf("opts.Save() = %v, want %v", err, goContext.Canceled)
		}
		if !canceling.canceled {
			t.Fatal("writer never reached threshold during k.SaveTo")
		}
		if aw.finalizeCalled.Load() {
			t.Error("Finalize() was called on BufWriter after mid-save writer timeout")
		}
		if !aw.closeCalled.Load() {
			t.Error("Close() was not called on BufWriter after mid-save writer timeout")
		}
		if saved, autosaved, saveErr := k.SaveStatus(); saved || autosaved || saveErr != nil {
			t.Fatalf("SaveStatus() = (%v, %v, %v), want (false, false, nil)", saved, autosaved, saveErr)
		}
		if err := Save(k, w, &state.SaveOpts{Destination: io.Discard, Resume: true}, &controlapi.SaveRestoreExecOpts{}); err != nil {
			t.Fatalf("subsequent Save() after mid-save timeout = %v, want nil", err)
		}
	})

	t.Run("mid_save_timeout_resume_false_sets_save_status_and_exits", func(t *testing.T) {
		k, w := bootSaveTestKernel(t)
		fs := &saveHookFS{}
		fs.vfsfs.Init(k.VFS(), saveHookFSType{}, fs)
		t.Cleanup(func() { fs.vfsfs.DecRef(k.SupervisorContext()) })

		var out bytes.Buffer
		aw := &trackingAsyncWriter{
			AsyncWriter: stateio.NewIOWriter(&out, 4096, 1 /* maxRanges */, 2 /* maxParallel */),
		}
		bw, err := stateio.NewBufWriter(aw, 8192)
		if err != nil {
			t.Fatalf("NewBufWriter: %v", err)
		}

		opts := &state.SaveOpts{
			Destination: bw,
			Resume:      false,
			Timeout:     250 * time.Millisecond,
		}
		defer opts.Close()
		if err := Save(k, w, opts, &controlapi.SaveRestoreExecOpts{}); !errors.Is(err, goContext.DeadlineExceeded) {
			t.Fatalf("Save(Resume=false) = %v, want %v", err, goContext.DeadlineExceeded)
		}
		if err := opts.Close(); err != nil {
			t.Fatalf("opts.Close(): %v", err)
		}
		if !fs.prepareSaveSawDeadline {
			t.Error("PrepareSave did not run with deadline (save aborted before k.SaveTo)")
		}
		if aw.finalizeCalled.Load() {
			t.Error("Finalize() was called on BufWriter after Resume=false timeout")
		}
		if !aw.closeCalled.Load() {
			t.Error("Close() was not called on BufWriter after Resume=false timeout")
		}
		if !k.TaskSet().IsExiting() {
			t.Error("TaskSet().IsExiting() = false after Resume=false timeout, want true")
		}
		if saved, autosaved, saveErr := k.SaveStatus(); saved || autosaved || !errors.Is(saveErr, goContext.DeadlineExceeded) {
			t.Fatalf("SaveStatus() = (%v, %v, %v), want (false, false, %v)", saved, autosaved, saveErr, goContext.DeadlineExceeded)
		}
	})

	t.Run("pre_pause_expired_ctx_closes_destination_without_finalize", func(t *testing.T) {
		k, w := bootSaveTestKernel(t)

		var out bytes.Buffer
		aw := &trackingAsyncWriter{
			AsyncWriter: stateio.NewIOWriter(&out, 4096, 1 /* maxRanges */, 2 /* maxParallel */),
		}
		bw, err := stateio.NewBufWriter(aw, 8192)
		if err != nil {
			t.Fatalf("NewBufWriter: %v", err)
		}

		expiredCtx, cancel := context.WithDeadline(k.SupervisorContext(), time.Now().Add(-time.Second))
		defer cancel()
		opts := &state.SaveOpts{
			Destination: bw,
			Resume:      true,
		}
		if err := opts.Save(expiredCtx, k, w); !errors.Is(err, goContext.DeadlineExceeded) {
			t.Fatalf("opts.Save(expired) = %v, want %v", err, goContext.DeadlineExceeded)
		}
		if err := opts.Close(); err != nil {
			t.Fatalf("opts.Close() = %v, want nil", err)
		}
		if aw.finalizeCalled.Load() {
			t.Error("Finalize() was called on BufWriter after pre-pause expired ctx")
		}
		if !aw.closeCalled.Load() {
			t.Error("Close() was not called on BufWriter after opts.Close()")
		}
		if k.TaskSet().IsExiting() {
			t.Error("TaskSet().IsExiting() = true after pre-pause expired ctx, want false")
		}
	})

	t.Run("parallel_pages_file_timeout_aborts_all_writers_without_finalize", func(t *testing.T) {
		k, w := bootSaveTestKernel(t)
		allocateKernelPages(t, k, 4<<20)
		fs := &saveHookFS{}
		fs.vfsfs.Init(k.VFS(), saveHookFSType{}, fs)
		t.Cleanup(func() { fs.vfsfs.DecRef(k.SupervisorContext()) })

		var stateOut, metaOut, pagesOut bytes.Buffer
		stateAW := &trackingAsyncWriter{
			AsyncWriter: stateio.NewIOWriter(&stateOut, 4096, 1 /* maxRanges */, 2 /* maxParallel */),
		}
		stateBW, err := stateio.NewBufWriter(stateAW, 8192)
		if err != nil {
			t.Fatalf("NewBufWriter(state): %v", err)
		}
		metaAW := &trackingAsyncWriter{
			AsyncWriter: stateio.NewIOWriter(&metaOut, 4096, 1 /* maxRanges */, 2 /* maxParallel */),
		}
		metaBW, err := stateio.NewBufWriter(metaAW, 8192)
		if err != nil {
			t.Fatalf("NewBufWriter(meta): %v", err)
		}
		pagesAW := &trackingAsyncWriter{
			AsyncWriter: stateio.NewIOWriter(&pagesOut, 4096, 1 /* maxRanges */, 2 /* maxParallel */),
		}

		opts := &state.SaveOpts{
			Destination:   stateBW,
			PagesMetadata: metaBW,
			PagesFile:     pagesAW,
			Resume:        true,
			Timeout:       250 * time.Millisecond,
		}
		defer opts.Close()
		if err := Save(k, w, opts, &controlapi.SaveRestoreExecOpts{}); !errors.Is(err, goContext.DeadlineExceeded) {
			t.Fatalf("Save(parallel) = %v, want %v", err, goContext.DeadlineExceeded)
		}
		if err := opts.Close(); err != nil {
			t.Fatalf("opts.Close(): %v", err)
		}
		for name, aw := range map[string]*trackingAsyncWriter{
			"state":         stateAW,
			"pagesMetadata": metaAW,
			"pagesFile":     pagesAW,
		} {
			if aw.finalizeCalled.Load() {
				t.Errorf("%s: Finalize() was called after timeout", name)
			}
			if !aw.closeCalled.Load() {
				t.Errorf("%s: Close() was not called after timeout", name)
			}
		}
	})

	t.Run("parallel_pages_file_mid_save_cancel_aborts_async_save", func(t *testing.T) {
		k, w := bootSaveTestKernel(t)
		allocateKernelPages(t, k, 4<<20)

		ctx, cancel := context.WithCancel(k.SupervisorContext())
		defer cancel()
		var stateOut, metaOut bytes.Buffer
		stateAW := &trackingAsyncWriter{
			AsyncWriter: stateio.NewIOWriter(&stateOut, 4096, 1 /* maxRanges */, 2 /* maxParallel */),
		}
		stateBW, err := stateio.NewBufWriter(stateAW, 8192)
		if err != nil {
			t.Fatalf("NewBufWriter(state): %v", err)
		}
		metaAW := &trackingAsyncWriter{
			AsyncWriter: stateio.NewIOWriter(&metaOut, 4096, 1 /* maxRanges */, 2 /* maxParallel */),
		}
		metaBW, err := stateio.NewBufWriter(metaAW, 8192)
		if err != nil {
			t.Fatalf("NewBufWriter(meta): %v", err)
		}
		pagesCanceling := &cancelAfterBytesWriter{
			threshold:        1 << 20,
			cancel:           cancel,
			yieldAfterCancel: true,
		}
		pagesAW := &trackingAsyncWriter{
			AsyncWriter: stateio.NewIOWriter(pagesCanceling, 64<<10, 1 /* maxRanges */, 1 /* maxParallel */),
		}

		opts := &state.SaveOpts{
			Destination:   stateBW,
			PagesMetadata: metaBW,
			PagesFile:     pagesAW,
			Resume:        true,
		}
		defer opts.Close()
		if err := opts.Save(ctx, k, w); !errors.Is(err, goContext.Canceled) {
			t.Fatalf("opts.Save(parallel) = %v, want %v", err, goContext.Canceled)
		}
		if !pagesCanceling.canceled {
			t.Fatal("pagesFile writer never reached cancellation threshold")
		}
		if pagesAW.finalizeCalled.Load() {
			t.Error("pagesFile: Finalize() was called after mid-save cancel")
		}
		if !pagesAW.closeCalled.Load() {
			t.Error("pagesFile: Close() was not called after mid-save cancel")
		}
		if !metaAW.closeCalled.Load() || !stateAW.closeCalled.Load() {
			t.Errorf("Close() not called on state (%v) or meta (%v)", stateAW.closeCalled.Load(), metaAW.closeCalled.Load())
		}
		if err := Save(k, w, &state.SaveOpts{Destination: io.Discard, Resume: true}, &controlapi.SaveRestoreExecOpts{}); err != nil {
			t.Fatalf("subsequent Save() after parallel cancel = %v, want nil", err)
		}
	})

	t.Run("post_pause_new_writer_failure_aborts_bufwriters", func(t *testing.T) {
		k, w := bootSaveTestKernel(t)
		var stateOut, metaOut bytes.Buffer
		stateAW := &trackingAsyncWriter{
			AsyncWriter: stateio.NewIOWriter(&stateOut, 4096, 1 /* maxRanges */, 2 /* maxParallel */),
		}
		stateBW, err := stateio.NewBufWriter(stateAW, 8192)
		if err != nil {
			t.Fatalf("NewBufWriter(state): %v", err)
		}
		metaAW := &trackingAsyncWriter{
			AsyncWriter: stateio.NewIOWriter(&metaOut, 4096, 1 /* maxRanges */, 2 /* maxParallel */),
		}
		metaBW, err := stateio.NewBufWriter(metaAW, 8192)
		if err != nil {
			t.Fatalf("NewBufWriter(meta): %v", err)
		}

		// Keys starting with "_" cause statefile.NewWriter to fail after
		// k.Pause() and before k.SaveTo(), exercising the !calledSaveTo path.
		opts := &state.SaveOpts{
			Destination:   stateBW,
			PagesMetadata: metaBW,
			Metadata:      map[string]string{"_invalid": "1"},
			Resume:        true,
		}
		if err := Save(k, w, opts, &controlapi.SaveRestoreExecOpts{}); err == nil {
			t.Fatal("Save(invalid metadata) = nil, want error")
		}
		if err := opts.Close(); err != nil {
			t.Fatalf("opts.Close(): %v", err)
		}
		if stateAW.finalizeCalled.Load() || metaAW.finalizeCalled.Load() {
			t.Errorf("Finalize() called on state (%v) or meta (%v) after NewWriter failure", stateAW.finalizeCalled.Load(), metaAW.finalizeCalled.Load())
		}
		if !stateAW.closeCalled.Load() || !metaAW.closeCalled.Load() {
			t.Errorf("Close() not called on state (%v) or meta (%v)", stateAW.closeCalled.Load(), metaAW.closeCalled.Load())
		}
	})

	t.Run("fs_save_canceled_aborts_bundle_bufwriters", func(t *testing.T) {
		k, _ := bootSaveTestKernel(t)
		var manifestOut, tarOut, metaOut, pagesOut bytes.Buffer
		manifestAW := &trackingAsyncWriter{AsyncWriter: stateio.NewIOWriter(&manifestOut, 4096, 1, 2)}
		manifestBW, err := stateio.NewBufWriter(manifestAW, 8192)
		if err != nil {
			t.Fatalf("NewBufWriter(manifest): %v", err)
		}
		tarAW := &trackingAsyncWriter{AsyncWriter: stateio.NewIOWriter(&tarOut, 4096, 1, 2)}
		tarBW, err := stateio.NewBufWriter(tarAW, 8192)
		if err != nil {
			t.Fatalf("NewBufWriter(tar): %v", err)
		}
		metaAW := &trackingAsyncWriter{AsyncWriter: stateio.NewIOWriter(&metaOut, 4096, 1, 2)}
		metaBW, err := stateio.NewBufWriter(metaAW, 8192)
		if err != nil {
			t.Fatalf("NewBufWriter(meta): %v", err)
		}
		pagesAW := &trackingAsyncWriter{AsyncWriter: stateio.NewIOWriter(&pagesOut, 4096, 1, 2)}

		canceledCtx, cancel := context.WithCancel(k.SupervisorContext())
		cancel()
		fsOpts := &kernel.FSSaveOpts{
			Bundles: []kernel.FSSaveBundle{{
				ManifestFile:      manifestBW,
				MultiTarFile:      tarBW,
				PagesMetadataFile: metaBW,
				PagesFile:         pagesAW,
			}},
		}
		if err := k.FSSave(canceledCtx, fsOpts); !errors.Is(err, goContext.Canceled) {
			t.Fatalf("FSSave(canceled) = %v, want %v", err, goContext.Canceled)
		}
		for name, aw := range map[string]*trackingAsyncWriter{
			"manifest":      manifestAW,
			"multiTar":      tarAW,
			"pagesMetadata": metaAW,
			"pagesFile":     pagesAW,
		} {
			if aw.finalizeCalled.Load() {
				t.Errorf("%s: Finalize() was called on canceled FSSave", name)
			}
			if !aw.closeCalled.Load() {
				t.Errorf("%s: Close() was not called on canceled FSSave", name)
			}
		}
	})
}
