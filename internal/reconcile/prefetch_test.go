package reconcile

import (
	"context"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	tg "github.com/Jagtech-Services/go-tari-grpc-lib/v3/tari_generated"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// Force the archive's second page to finish its header check before the
// first page can return a single body. Drop a partial second page once.
type delayedArchive struct {
	*archive
	first, second chan struct{}
	attempts      atomic.Int32
}

func (a *delayedArchive) GetBlocks(req *tg.GetBlocksRequest, stream tg.BaseNode_GetBlocksServer) error {
	switch req.Heights[0] {
	case 0:
		if a.first != nil {
			close(a.first)
			select {
			case <-a.second:
			case <-stream.Context().Done():
				return stream.Context().Err()
			}
		}
	case 2:
		if a.first != nil {
			select {
			case <-a.first:
			case <-stream.Context().Done():
				return stream.Context().Err()
			}
		}
		if a.attempts.Add(1) == 1 {
			if err := stream.Send(&tg.HistoricalBlock{Block: a.rows[3].Block}); err != nil {
				return err
			}
			return status.Error(codes.Unavailable, "remote-private-message")
		}
	}
	return a.archive.GetBlocks(req, stream)
}

func (a *delayedArchive) ListHeaders(req *tg.ListHeadersRequest, stream tg.BaseNode_ListHeadersServer) error {
	if a.second != nil && req.FromHeight == 2 && req.NumHeaders == 2 {
		defer close(a.second)
	}
	return a.archive.ListHeaders(req, stream)
}

func TestPrefetchEquivalentWithWitness(t *testing.T) {
	d, opts := witnessFixture(t)
	opts.BatchSize = 2
	run := func(prefetch bool) (report, witnessReport, []string) {
		a := &delayedArchive{archive: fixture(t, "")}
		if prefetch {
			a.first, a.second = make(chan struct{}), make(chan struct{})
		}
		w := &witnessNode{archive: fixture(t, "retry"), nextFloor: 2}
		// The first page refreshes the pruning floor. The second uses it.
		for _, h := range []uint64{1, 2} {
			w.rows[h].Difficulty.NumCoinbases, w.rows[h].Difficulty.CoinbaseExtras = 0, nil
		}
		o := opts
		o.Archive, o.HeaderWitness, o.Prefetch = serve(t, a), serve(t, w), prefetch
		main, text := compare(t, d, o, true, true)
		result := witnessResult(t, text)
		if !result.Complete || main.Retries != 1 || result.Retries != 1 || result.PrunedOmissions != 2 || result.FirstDifference != 1 || result.LastDifference != 2 || a.attempts.Load() != 2 || w.probes.Load() != 3 {
			t.Fatalf("incorrect retries or pruning observations: %s", text)
		}
		lines := strings.Split(text, "\n")
		if !strings.Contains(lines[0], `"prefetch":`+strconv.FormatBool(prefetch)) {
			t.Fatalf("missing prefetch mode: %s", lines[0])
		}
		var batches []string
		for _, line := range lines {
			if strings.Contains(line, `"type":"batch"`) {
				batches = append(batches, line)
			}
		}
		if len(batches) != 3 || !strings.Contains(batches[1], `"retries":1`) {
			t.Fatalf("wrong page retry attribution: %v", batches)
		}
		result.Endpoint = "" // each test peer has its own loopback port
		return main, result, batches
	}
	before, witness, batches := run(false)
	after, corroboration, ordered := run(true)
	if !reflect.DeepEqual(before, after) || !reflect.DeepEqual(witness, corroboration) || !slices.Equal(batches, ordered) {
		t.Fatalf("prefetch changed evidence: %v / %v", batches, ordered)
	}
}

func TestPrefetchRejectsPartialSecondPage(t *testing.T) {
	d, o := witnessFixture(t)
	o.BatchSize, o.Prefetch = 2, true
	for _, fault := range []string{"archive", "witness"} {
		t.Run(fault, func(t *testing.T) {
			opts := o
			w := &witnessNode{archive: fixture(t, "")}
			if fault == "archive" {
				opts.Archive = serve(t, fixture(t, "missing block"))
			} else {
				w.fault = "missing target"
			}
			opts.HeaderWitness = serve(t, w)
			main, text := compare(t, d, opts, false, false)
			result := witnessResult(t, text)
			if main.Index.Blocks != 2 || main.Archive.Blocks != 2 || result.Headers != 2 || result.Complete || strings.Count(text, `"type":"batch"`) != 1 || !strings.Contains(text, "[2,3]") {
				t.Fatalf("partial or later page entered evidence: %s", text)
			}
		})
	}
}

// Hold both speculative streams open until an error in the first page
// cancels them. No request for height four should be made.
type blockedArchive struct {
	*archive
	started, witnessStarted, stopped chan struct{}
}

func (a *blockedArchive) GetBlocks(req *tg.GetBlocksRequest, s tg.BaseNode_GetBlocksServer) error {
	a.requests.Add(1)
	if req.Heights[0] == 2 {
		close(a.started)
		<-s.Context().Done()
		close(a.stopped)
		return s.Context().Err()
	}
	for _, started := range []chan struct{}{a.started, a.witnessStarted} {
		select {
		case <-started:
		case <-s.Context().Done():
			return s.Context().Err()
		}
	}
	return status.Error(codes.InvalidArgument, "remote-private-message")
}

type blockedWitness struct{ *witnessNode }

func (w blockedWitness) GetNetworkDifficulty(req *tg.HeightRequest, s tg.BaseNode_GetNetworkDifficultyServer) error {
	if req.StartHeight == 2 {
		close(w.started)
		<-s.Context().Done()
		close(w.stopped)
		return s.Context().Err()
	}
	return w.archive.GetNetworkDifficulty(req, s)
}

func TestPrefetchStopsBothPeers(t *testing.T) {
	d, o := witnessFixture(t)
	w := blockedWitness{&witnessNode{archive: fixture(t, ""), started: make(chan struct{}), stopped: make(chan struct{})}}
	a := &blockedArchive{archive: fixture(t, ""), started: make(chan struct{}), witnessStarted: w.started, stopped: make(chan struct{})}
	o.Archive, o.HeaderWitness = serve(t, a), serve(t, w)
	o.BatchSize, o.Prefetch = 2, true
	main, text := compare(t, d, o, false, false)
	if a.requests.Load() != 2 || main.Archive.Blocks != 0 || witnessResult(t, text).Headers != 0 || main.Retries != 0 || !strings.Contains(text, "[0,1]") {
		t.Fatalf("wrong failure evidence: %s", text)
	}
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	for _, stopped := range []chan struct{}{a.stopped, w.stopped} {
		select {
		case <-stopped:
		case <-ctx.Done():
			t.Fatal("speculative stream left open")
		}
	}
}
