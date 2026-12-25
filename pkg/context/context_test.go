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

package context

import (
	"context"
	"errors"
	"testing"
	"time"
)

type (
	testKey  struct{}
	otherKey struct{}
)

func TestWithDeadlineAndTimeout(t *testing.T) {
	parent := WithValue(Background(), testKey{}, "preserved")

	t.Run("cancel_and_value_preservation", func(t *testing.T) {
		deadline := time.Now().Add(time.Minute)
		ctx, cancel := WithDeadline(parent, deadline)
		defer cancel()
		if got, ok := ctx.Deadline(); !ok || !got.Equal(deadline) {
			t.Fatalf("Deadline() = (%v, %v), want (%v, true)", got, ok, deadline)
		}
		if got := ctx.Value(testKey{}); got != "preserved" {
			t.Errorf("Value(testKey{}) = %v, want %q", got, "preserved")
		}
		if ctx.Err() != nil {
			t.Errorf("Err() before cancel = %v, want nil", ctx.Err())
		}
		cancel()
		<-ctx.Done()
		if !errors.Is(ctx.Err(), context.Canceled) {
			t.Errorf("Err() after cancel = %v, want %v", ctx.Err(), context.Canceled)
		}
	})

	t.Run("expired_deadline", func(t *testing.T) {
		ctx, cancel := WithDeadline(parent, time.Now().Add(-time.Second))
		defer cancel()
		<-ctx.Done()
		if !errors.Is(ctx.Err(), context.DeadlineExceeded) {
			t.Errorf("Err() = %v, want %v", ctx.Err(), context.DeadlineExceeded)
		}
	})

	t.Run("with_timeout_expires", func(t *testing.T) {
		ctx, cancel := WithTimeout(parent, time.Millisecond)
		defer cancel()
		<-ctx.Done()
		if !errors.Is(ctx.Err(), context.DeadlineExceeded) {
			t.Errorf("Err() = %v, want %v", ctx.Err(), context.DeadlineExceeded)
		}
		if got := ctx.Value(testKey{}); got != "preserved" {
			t.Errorf("Value(testKey{}) = %v, want %q", got, "preserved")
		}
	})

	t.Run("with_value_inherits_deadline", func(t *testing.T) {
		ctx, cancel := WithDeadline(parent, time.Now().Add(-time.Second))
		defer cancel()
		child := WithValue(ctx, otherKey{}, 123)
		if !errors.Is(child.Err(), context.DeadlineExceeded) {
			t.Errorf("child.Err() = %v, want %v", child.Err(), context.DeadlineExceeded)
		}
		if got := child.Value(testKey{}); got != "preserved" {
			t.Errorf("child.Value(testKey{}) = %v, want %q", got, "preserved")
		}
		if got := child.Value(otherKey{}); got != 123 {
			t.Errorf("child.Value(otherKey{}) = %v, want 123", got)
		}
	})

	t.Run("with_cancel", func(t *testing.T) {
		ctx, cancel := WithCancel(parent)
		defer cancel()
		if _, ok := ctx.Deadline(); ok {
			t.Error("WithCancel Deadline() = true, want false")
		}
		if got := ctx.Value(testKey{}); got != "preserved" {
			t.Errorf("Value(testKey{}) = %v, want %q", got, "preserved")
		}
		cancel()
		select {
		case <-ctx.Done():
		default:
			t.Error("Done() not closed synchronously on cancel")
		}
		if !errors.Is(ctx.Err(), context.Canceled) {
			t.Errorf("Err() = %v, want %v", ctx.Err(), context.Canceled)
		}
	})

	t.Run("earlier_parent_deadline_preserved", func(t *testing.T) {
		earlier := time.Now().Add(time.Minute)
		p, pCancel := WithDeadline(parent, earlier)
		defer pCancel()
		c, cCancel := WithDeadline(p, earlier.Add(time.Hour))
		defer cCancel()
		if got, ok := c.Deadline(); !ok || !got.Equal(earlier) {
			t.Fatalf("child Deadline() = (%v, %v), want earlier parent deadline (%v, true)", got, ok, earlier)
		}
	})

	t.Run("parent_cancel_propagates_synchronously_and_cause_works", func(t *testing.T) {
		p, pCancel := WithDeadline(parent, time.Now().Add(time.Minute))
		defer pCancel()
		mid := WithValue(p, otherKey{}, "mid")
		c, cCancel := WithDeadline(mid, time.Now().Add(2*time.Minute))
		defer cCancel()

		stdChild, stdCancel := context.WithCancelCause(c)
		defer stdCancel(nil)

		// Canceling p must synchronously cancel c and stdChild without a
		// background propagation goroutine (requiring Value to delegate
		// stdlib's internal cancelCtxKey).
		pCancel()
		select {
		case <-c.Done():
		default:
			t.Error("child Done() not closed synchronously on parent cancel")
		}
		select {
		case <-stdChild.Done():
		default:
			t.Error("stdChild Done() not closed synchronously on parent cancel")
		}
		if !errors.Is(context.Cause(c), context.Canceled) {
			t.Errorf("Cause(c) = %v, want %v", context.Cause(c), context.Canceled)
		}
		if !errors.Is(context.Cause(stdChild), context.Canceled) {
			t.Errorf("Cause(stdChild) = %v, want %v", context.Cause(stdChild), context.Canceled)
		}
		if got := c.Value(otherKey{}); got != "mid" {
			t.Errorf("c.Value(otherKey{}) = %v, want %q", got, "mid")
		}
		if got := c.Value(testKey{}); got != "preserved" {
			t.Errorf("c.Value(testKey{}) = %v, want %q", got, "preserved")
		}

		// Verify custom Cause on a child derived from WithDeadline.
		causeErr := errors.New("custom cancel cause")
		p2, p2Cancel := WithDeadline(parent, time.Now().Add(time.Minute))
		defer p2Cancel()
		c2, c2Cancel := context.WithCancelCause(p2)
		c2Cancel(causeErr)
		if got := context.Cause(c2); !errors.Is(got, causeErr) {
			t.Errorf("Cause(c2) = %v, want %v", got, causeErr)
		}
	})
}
