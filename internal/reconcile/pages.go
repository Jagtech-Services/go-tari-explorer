package reconcile

import (
	"context"
	"fmt"
	"iter"
	"sync"
	"time"

	"github.com/Jagtech-Services/go-tari-explorer/internal/nodeclient"
)

type archivePage struct {
	lo, hi                  uint64
	blocks                  []nodeclient.VerifiedBlock
	witness                 []witnessRow
	retries, witnessRetries uint64
	splits                  uint64
	err                     error
}

type pageReader struct {
	archive, witness *nodeclient.Candidate
	splitOnTimeout   bool
	interval         time.Duration
}

// A page owns its retry counters and results. Capture the pinned candidates,
// never the mutable witness state. A terminal error cancels the other peer's
// request for this page. GetVerifiedRange keeps all three archive RPCs serial.
func (reader pageReader) fetch(ctx context.Context, p *archivePage) {
	ctx, cancel := context.WithCancelCause(ctx)
	defer cancel(nil)
	want := int(p.hi - p.lo + 1)
	var wg sync.WaitGroup
	if reader.witness != nil {
		wg.Go(func() {
			var rpc manifest
			rows, err := retryArchive(ctx, &rpc, func() ([]witnessRow, error) {
				return fetchWitness(ctx, reader.witness, p.lo, p.hi)
			})
			p.witnessRetries = rpc.retries
			if err != nil || len(rows) != want {
				cancel(fmt.Errorf("header witness range failed or incomplete [%d,%d]", p.lo, p.hi))
				return
			}
			p.witness = rows
		})
	}
	read := archiveRead{peer: reader.archive, split: reader.splitOnTimeout, interval: reader.interval}
	rows, err := read.fetch(ctx, p.lo, p.hi, 0)
	p.retries, p.splits = read.rpc.retries, read.rpc.splits
	if err != nil || len(rows) != want {
		if p.splits > 0 {
			cancel(fmt.Errorf("split archive range failed or inconsistent [%d,%d]", p.lo, p.hi))
		} else {
			cancel(fmt.Errorf("archive range failed or incomplete [%d,%d]", p.lo, p.hi))
		}
	}
	wg.Wait()
	p.err = context.Cause(ctx)
	if p.err == nil {
		p.blocks = rows
	}
}

// Only the consumer touches PostgreSQL, the manifest and consensus state.
// Keep a single lookahead slot. Returning from the consumer cancels and
// joins that slot before either client closes, even on a manifest error.
func readPages(ctx context.Context, from, to uint64, o Options, fetch func(context.Context, *archivePage)) iter.Seq[*archivePage] {
	return func(yield func(*archivePage) bool) {
		ctx, cancel := context.WithCancel(ctx)
		var pending *archivePage
		var ready <-chan struct{}
		defer func() {
			cancel()
			if ready != nil {
				<-ready
			}
		}()
		for lo := from; lo <= to; {
			if lo > from {
				if err := pause(ctx, o.BatchInterval); err != nil {
					yield(&archivePage{err: err})
					return
				}
			}
			hi := min(to, lo+o.BatchSize-1)
			page, done := pending, ready
			pending, ready = nil, nil
			// Avoid another speculative read if this page has already failed.
			select {
			case <-done:
				if page.err != nil {
					yield(page)
					return
				}
			default:
			}
			if o.Prefetch && hi < to {
				next := &archivePage{lo: hi + 1, hi: min(to, hi+o.BatchSize)}
				finished := make(chan struct{})
				pending, ready = next, finished
				go func() {
					defer close(finished)
					fetch(ctx, next)
				}()
			}
			if page == nil {
				page = &archivePage{lo: lo, hi: hi}
				fetch(ctx, page)
			} else {
				<-done
			}
			if !yield(page) || page.err != nil {
				return
			}
			lo = hi + 1
		}
	}
}
