package keystream_test

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/djylb/keysync/keystream"
	"github.com/djylb/lifecycle/backoff"
	"github.com/djylb/timeshim"
)

func TestSenderLifecycle(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		mark := []byte("|")
		s := keystream.NewSender(func(b []byte, r keystream.Record[int, string]) []byte {
			if r.Gone {
				return fmt.Appendf(b, "-%s;", r.Key)
			}
			return fmt.Appendf(b, "%s=%s;", r.Key, r.Body)
		}, mark)
		key, body := []byte("b"), []byte("1")
		s.Put(0, key, body)
		key[0], body[0], mark[0] = 'x', '9', '!'

		calls := 0
		s.PutCurrent(0, []byte("a"), nil, func() []byte {
			calls++
			return fmt.Append(nil, calls)
		})
		stale := false
		s.Stale = func() bool { return stale }
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		var frames bytes.Buffer
		var opens, releases int
		go s.Run(ctx, timeshim.Real, &backoff.Backoff{}, time.Second, func(context.Context) (io.Writer, func(), error) {
			opens++
			return &frames, func() { releases++ }, nil
		})

		check := func(want string, wantOpens, wantReleases int) {
			t.Helper()
			synctest.Wait()
			if got := frames.String(); got != want || opens != wantOpens || releases != wantReleases {
				t.Fatalf("frames %q, opens %d, releases %d; want %q, %d, %d",
					got, opens, releases, want, wantOpens, wantReleases)
			}
			frames.Reset()
		}
		check("b=1;a=1;|", 1, 0)
		s.Reset()
		check("", 1, 0)
		s.Put(0, []byte("b"), []byte("2"))
		check("b=2;", 1, 0)
		stale = true
		s.Reset()
		check("b=2;a=2;|", 2, 1)
		key[0] = 'b'
		s.Delete(0, key)
		key[0] = 'x'
		check("-b;", 2, 1)
		s.Put(0, []byte("b"), []byte("3"))
		check("b=3;", 2, 1)
		s.Reset()
		check("a=3;b=3;|", 3, 2)
		cancel()
		check("", 3, 3)
	})
}

type retrySchedule struct {
	delay    atomic.Int64
	attempts int
}

func (s *retrySchedule) Next() time.Duration {
	s.attempts++
	return time.Duration(s.delay.Load())
}

func (s *retrySchedule) Reset() { s.attempts = 0 }

func TestSenderRetrySchedule(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		s := keystream.NewSender(func(b []byte, _ keystream.Record[int, int]) []byte { return b }, nil)
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		bo := &retrySchedule{}
		bo.delay.Store(int64(2 * time.Second))
		var attempts []time.Duration
		start := time.Now()
		go s.Run(ctx, timeshim.Real, bo, time.Minute, func(context.Context) (io.Writer, func(), error) {
			attempts = append(attempts, time.Since(start))
			if len(attempts) == 3 {
				return io.Discard, func() {}, nil
			}
			return nil, nil, io.ErrClosedPipe
		})
		synctest.Wait()
		bo.delay.Store(int64(5 * time.Second))
		time.Sleep(7 * time.Second)
		synctest.Wait()
		if len(attempts) != 3 || attempts[0] != 0 || attempts[1] != 2*time.Second || attempts[2] != 7*time.Second || bo.attempts != 2 {
			t.Fatalf("open times %v, retries %d", attempts, bo.attempts)
		}
	})
}

func TestCancelDuringSnapshot(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	s := keystream.NewSender(func(b []byte, r keystream.Record[int, int]) []byte {
		return append(b, r.Key...)
	}, []byte("|"))
	s.PutCurrent(0, []byte("a"), nil, func() []byte {
		cancel()
		return nil
	})
	var frames bytes.Buffer
	var releases int
	bo := &retrySchedule{}
	s.Run(ctx, timeshim.Real, bo, time.Second, func(context.Context) (io.Writer, func(), error) {
		return &frames, func() { releases++ }, nil
	})
	if frames.Len() != 0 || releases != 1 || bo.attempts != 0 {
		t.Fatalf("after cancellation: frames %q, releases %d, retries %d", frames.String(), releases, bo.attempts)
	}
}

func TestReleaseOnEncoderPanic(t *testing.T) {
	t.Parallel()
	s := keystream.NewSender(func([]byte, keystream.Record[int, int]) []byte {
		panic("encoder")
	}, nil)
	s.Put(0, nil, nil)
	releases := 0
	defer func() {
		if recover() != "encoder" || releases != 1 {
			t.Fatalf("expected encoder panic and one release, releases = %d", releases)
		}
	}()
	s.Run(t.Context(), timeshim.Real, &retrySchedule{}, time.Second, func(context.Context) (io.Writer, func(), error) {
		return io.Discard, func() { releases++ }, nil
	})
}

func BenchmarkSenderSnapshot(b *testing.B) {
	s := keystream.NewSender(func(buf []byte, _ keystream.Record[int, int]) []byte {
		return buf
	}, []byte("|"))
	for i := range byte(100) {
		s.Put(0, []byte{i}, nil)
	}
	b.ReportAllocs()
	for b.Loop() {
		ctx, cancel := context.WithCancel(b.Context())
		s.Run(ctx, timeshim.Real, &retrySchedule{}, time.Second, func(context.Context) (io.Writer, func(), error) {
			return stopWriter(cancel), func() {}, nil
		})
		cancel()
	}
}

type stopWriter context.CancelFunc

func (stop stopWriter) Write(p []byte) (int, error) {
	stop()
	return len(p), nil
}
