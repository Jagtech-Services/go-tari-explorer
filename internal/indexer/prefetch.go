package indexer

import (
	"context"

	"github.com/Jagtech-Services/go-tari-explorer/internal/nodeclient"
)

// An optional append-only backfill keeps at most one later page in flight.
// A page contains raw, verified RPCs only. All parent checks, projection,
// fork choice and SQL publication stay on the single ordered consumer.
type archiveReader struct {
	end, size uint64
	pending   *pendingPage
}

type pendingPage struct {
	peer        *nodeclient.Candidate
	first, last uint64
	done        chan struct{}
	cancel      context.CancelFunc
	rows        []nodeclient.VerifiedBlock
	err         error
}

func (r *archiveReader) close() {
	if r != nil && r.pending != nil {
		r.pending.cancel()
		<-r.pending.done
		r.pending = nil
	}
}

func (r *archiveReader) page(ctx context.Context, peer *nodeclient.Candidate, first, last uint64) ([]nodeclient.VerifiedBlock, error) {
	if r == nil {
		return peer.GetVerifiedRange(ctx, first, last)
	}
	prev := r.pending
	// A new eligibility probe creates new candidates even at the same URI.
	// Discard the old observation on any cursor, source or selection change.
	if prev != nil && (prev.peer != peer || prev.first != first || prev.last != last) {
		r.close()
		prev = nil
	}
	if prev != nil {
		r.pending = nil
		defer prev.cancel()
		select {
		case <-prev.done:
			if prev.err != nil {
				return nil, prev.err
			}
		default:
		}
	}
	// A fresh peer and checkpoint are mandatory before the final page.
	if last+r.size < r.end && ctx.Err() == nil {
		slotCtx, cancel := context.WithCancel(ctx)
		p := &pendingPage{first: last + 1, last: last + r.size, peer: peer, done: make(chan struct{}), cancel: cancel}
		r.pending = p
		go func() {
			defer close(p.done)
			p.rows, p.err = p.peer.GetVerifiedRange(slotCtx, p.first, p.last)
		}()
	}
	if prev == nil {
		return peer.GetVerifiedRange(ctx, first, last)
	}
	<-prev.done
	return prev.rows, prev.err
}
