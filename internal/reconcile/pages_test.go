package reconcile

import (
	"context"
	"errors"
	"slices"
	"testing"
	"testing/synctest"
	"time"
)

func TestPrefetchOptions(t *testing.T) {
	o := Options{Archive: "archive.invalid:1", Independent: true, Full: true, BatchSize: 1}
	if o.Prefetch || o.Validate(nil) != nil {
		t.Fatal("default must be one page")
	}
	o.Prefetch = true
	if err := o.Validate(nil); err != nil {
		t.Fatal(err)
	}
	o.BatchInterval = time.Nanosecond
	if err := o.Validate(nil); err == nil {
		t.Fatal("prefetch accepted with strict pacing")
	}
}

func TestReadPagesWindow(t *testing.T) {
	for _, tc := range []struct {
		name     string
		prefetch bool
		end      uint64
		first    []uint64
	}{
		{"default", false, 7, []uint64{1}},
		{"one page", true, 2, []uint64{1}},
		{"out of order", true, 7, []uint64{1, 3}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				gates := map[uint64]chan struct{}{}
				for h := uint64(1); h <= tc.end; h += 2 {
					gates[h] = make(chan struct{})
				}
				started := make(chan uint64, 10)
				drain := func() []uint64 {
					var seen []uint64
					for len(started) > 0 {
						seen = append(seen, <-started)
					}
					slices.Sort(seen)
					return seen
				}
				fetch := func(ctx context.Context, page *archivePage) {
					started <- page.lo
					select {
					case <-gates[page.lo]:
					case <-ctx.Done():
						page.err = ctx.Err()
					}
				}
				var seen []uint64
				go func() {
					o := Options{BatchSize: 2, Prefetch: tc.prefetch}
					for p := range readPages(t.Context(), 1, tc.end, o, fetch) {
						if p.err != nil {
							t.Errorf("unexpected failure: %v", p.err)
						}
						for h := p.lo; h <= p.hi; h++ {
							seen = append(seen, h)
						}
					}
				}()
				synctest.Wait()
				if got := drain(); !slices.Equal(got, tc.first) {
					t.Fatalf("initial pages %v, want %v", got, tc.first)
				}
				if len(tc.first) == 2 {
					close(gates[3])
					synctest.Wait()
					if len(seen) != 0 || len(started) != 0 {
						t.Fatalf("advanced past blocked page: %v", seen)
					}
					delete(gates, 3)
				}
				for _, release := range gates {
					close(release)
				}
				synctest.Wait()
				if len(seen) != int(tc.end) {
					t.Fatalf("coverage: %v", seen)
				}
				for i, h := range seen {
					if h != uint64(i+1) {
						t.Fatalf("out of order: %v", seen)
					}
				}
			})
		})
	}
}

func TestReadPagesJoinsOnConsumerExit(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ready, canceled := make(chan struct{}), make(chan struct{})
		cleanup, returned := make(chan struct{}), make(chan struct{})
		fetch := func(ctx context.Context, p *archivePage) {
			if p.lo == 0 {
				<-ready
				return
			}
			close(ready)
			<-ctx.Done()
			close(canceled)
			<-cleanup
		}
		go func() {
			defer close(returned)
			for range readPages(t.Context(), 0, 4, Options{Prefetch: true, BatchSize: 2}, fetch) {
				return
			}
		}()
		synctest.Wait()
		select {
		case <-canceled:
		default:
			t.Fatal("outstanding page not canceled")
		}
		select {
		case <-returned:
			t.Fatal("returned before pending page cleanup")
		default:
		}
		close(cleanup)
		<-returned
	})
}

func TestReadPagesStopsAtKnownFailure(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		release := make(chan struct{})
		incomplete := errors.New("incomplete")
		fetch := func(_ context.Context, p *archivePage) {
			switch p.lo {
			case 0:
				<-release
			case 1:
				p.err = incomplete
			default:
				t.Error("read past known failure")
			}
		}
		var pages []*archivePage
		go func() {
			for p := range readPages(t.Context(), 0, 3, Options{Prefetch: true, BatchSize: 1}, fetch) {
				pages = append(pages, p)
			}
		}()
		synctest.Wait()
		close(release)
		synctest.Wait()
		if len(pages) != 2 || pages[0].err != nil || pages[1].err != incomplete {
			t.Fatalf("wrong failure order: %+v", pages)
		}
	})
}
