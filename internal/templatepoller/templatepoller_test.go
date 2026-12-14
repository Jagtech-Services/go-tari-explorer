package templatepoller

import (
	"context"
	"errors"
	"math"
	"testing"
	"testing/synctest"
	"time"

	"github.com/Jagtech-Services/go-tari-grpc-lib/v3/tari_generated"

	"github.com/Jagtech-Services/go-tari-explorer/internal/db"
)

// fakeFetcher is a Fetcher backed by an in-memory canned response/error, no live GRPC
// connection required - this is the seam that makes Poller.Tick/Run unit-testable per
// this package's doc comment.
type fakeFetcher struct {
	// resp maps a requested algo to the response to return for it. errs maps a
	// requested algo to the error to return for it (checked before resp).
	resp map[tari_generated.PowAlgo_PowAlgos]*tari_generated.NewBlockTemplateResponse
	errs map[tari_generated.PowAlgo_PowAlgos]error

	// calls counts how many times GetNewBlockTemplate was invoked in total, and
	// callsByAlgo counts per-algo, so tests can assert on tick/call counts without
	// racing on wall-clock timing.
	calls       int
	callsByAlgo map[tari_generated.PowAlgo_PowAlgos]int
}

func (f *fakeFetcher) GetNewBlockTemplate(ctx context.Context, algo tari_generated.PowAlgo_PowAlgos) (*tari_generated.NewBlockTemplateResponse, error) {
	f.calls++
	if f.callsByAlgo == nil {
		f.callsByAlgo = map[tari_generated.PowAlgo_PowAlgos]int{}
	}
	f.callsByAlgo[algo]++

	if err, ok := f.errs[algo]; ok {
		return nil, err
	}
	if resp, ok := f.resp[algo]; ok {
		return resp, nil
	}
	return &tari_generated.NewBlockTemplateResponse{}, nil
}

// fakeSnapshotUpserter is a SnapshotUpserter backed by an in-memory slice, no real
// Postgres connection required - mirrors fakeFetcher's rationale, and lets this
// package's tests assert on exactly which snapshots were upserted (and how many times)
// without a database at all.
type fakeSnapshotUpserter struct {
	// Track updates to an existing height separately from insertions.
	positions map[[2]any]int
	rows      []db.TemplateDifficultySnapshot

	err error
	// calls counts how many times UpsertTemplateDifficultySnapshot was invoked.
	calls int
}

func (f *fakeSnapshotUpserter) UpsertTemplateDifficultySnapshot(ctx context.Context, s db.TemplateDifficultySnapshot) (bool, error) {
	f.calls++
	if f.err != nil {
		return false, f.err
	}
	if f.positions == nil {
		f.positions = map[[2]any]int{}
	}
	key := [2]any{s.Algo, s.Height}
	if i, ok := f.positions[key]; ok {
		if !s.RecordedAt.Before(f.rows[i].RecordedAt) {
			f.rows[i] = s
		}
		return false, nil
	}
	f.positions[key] = len(f.rows)
	f.rows = append(f.rows, s)
	return true, nil
}

// TestTick_HappyPathAllFourAlgos proves one Tick call fetches all 4 pow-algos' block
// templates and upserts one template_difficulty_snapshots row per algo, with the
// fetched height/target_difficulty/reward and a deterministic (fake-clock) RecordedAt
// carried through correctly.
func TestTick_HappyPathAllFourAlgos(t *testing.T) {
	fixedTime := time.Date(2026, 9, 1, 12, 0, 0, 0, time.UTC)

	template := func(height, targetDifficulty, reward uint64) *tari_generated.NewBlockTemplateResponse {
		return &tari_generated.NewBlockTemplateResponse{
			NewBlockTemplate: &tari_generated.NewBlockTemplate{
				Header: &tari_generated.NewBlockHeaderTemplate{PrevHash: make([]byte, 32), Height: height},
			},
			MinerData: &tari_generated.MinerData{TargetDifficulty: targetDifficulty, Reward: reward},
		}
	}

	fetcher := &fakeFetcher{
		resp: map[tari_generated.PowAlgo_PowAlgos]*tari_generated.NewBlockTemplateResponse{
			tari_generated.PowAlgo_POW_ALGOS_RANDOMXM: template(1000, 111, 5000),
			tari_generated.PowAlgo_POW_ALGOS_SHA3X:    template(2000, 222, 5001),
			tari_generated.PowAlgo_POW_ALGOS_RANDOMXT: template(3000, 333, 5002),
			tari_generated.PowAlgo_POW_ALGOS_CUCKAROO: template(4000, 444, 5003),
		},
	}
	upserter := &fakeSnapshotUpserter{}

	poller := New(fetcher, upserter)
	poller.Now = func() time.Time { return fixedTime }

	n, err := poller.Tick(context.Background())
	if err != nil {
		t.Fatalf("Tick: %v", err)
	}
	if n != 4 {
		t.Fatalf("expected 4 rows inserted across the 4 algos, got %d", n)
	}
	if fetcher.calls != 4 {
		t.Fatalf("expected exactly 4 fetch calls (one per algo), got %d", fetcher.calls)
	}
	if len(upserter.rows) != 4 {
		t.Fatalf("expected exactly 4 upserted rows, got %d: %+v", len(upserter.rows), upserter.rows)
	}

	byAlgo := map[string]db.TemplateDifficultySnapshot{}
	for _, r := range upserter.rows {
		byAlgo[r.Algo] = r
	}
	if rxm := byAlgo["RXM"]; rxm.Height != 1000 || rxm.TargetDifficulty != 111 || rxm.Reward != 5000 {
		t.Errorf("unexpected RXM snapshot: %+v", rxm)
	}
	if sha := byAlgo["SHA3X"]; sha.Height != 2000 || sha.TargetDifficulty != 222 || sha.Reward != 5001 {
		t.Errorf("unexpected SHA3X snapshot: %+v", sha)
	}
	if rxt := byAlgo["RXT"]; rxt.Height != 3000 || rxt.TargetDifficulty != 333 || rxt.Reward != 5002 {
		t.Errorf("unexpected RXT snapshot: %+v", rxt)
	}
	if c29 := byAlgo["C29"]; c29.Height != 4000 || c29.TargetDifficulty != 444 || c29.Reward != 5003 {
		t.Errorf("unexpected C29 snapshot: %+v", c29)
	}
	for algo, r := range byAlgo {
		if !r.RecordedAt.Equal(fixedTime) {
			t.Errorf("expected RecordedAt %v for algo %s, got %v", fixedTime, algo, r.RecordedAt)
		}
	}
}

// TestTick_OneAlgoFetchErrorDoesNotBlockOthers proves that when one algo's
// GetNewBlockTemplate call fails, the other 3 algos are still fetched and upserted in
// the same tick, and Tick returns the first error encountered rather than swallowing
// it, matching difficultypoller.Poller.Tick's "log and continue" aggregation style.
func TestTick_OneAlgoFetchErrorDoesNotBlockOthers(t *testing.T) {
	template := func(height, targetDifficulty, reward uint64) *tari_generated.NewBlockTemplateResponse {
		return &tari_generated.NewBlockTemplateResponse{
			NewBlockTemplate: &tari_generated.NewBlockTemplate{
				Header: &tari_generated.NewBlockHeaderTemplate{PrevHash: make([]byte, 32), Height: height},
			},
			MinerData: &tari_generated.MinerData{TargetDifficulty: targetDifficulty, Reward: reward},
		}
	}

	fetcher := &fakeFetcher{
		resp: map[tari_generated.PowAlgo_PowAlgos]*tari_generated.NewBlockTemplateResponse{
			tari_generated.PowAlgo_POW_ALGOS_SHA3X:    template(2000, 222, 5001),
			tari_generated.PowAlgo_POW_ALGOS_RANDOMXT: template(3000, 333, 5002),
			tari_generated.PowAlgo_POW_ALGOS_CUCKAROO: template(4000, 444, 5003),
		},
		errs: map[tari_generated.PowAlgo_PowAlgos]error{
			tari_generated.PowAlgo_POW_ALGOS_RANDOMXM: errors.New("boom: RXM node unreachable"),
		},
	}
	upserter := &fakeSnapshotUpserter{}

	poller := New(fetcher, upserter)

	n, err := poller.Tick(context.Background())
	if err == nil {
		t.Fatal("expected Tick to return the RXM fetch error")
	}
	if n != 3 {
		t.Fatalf("expected the other 3 algos to still be inserted despite RXM's fetch error, got %d", n)
	}
	if fetcher.calls != 4 {
		t.Fatalf("expected all 4 algos to be attempted (RXM's failure shouldn't skip the rest), got %d calls", fetcher.calls)
	}
	if len(upserter.rows) != 3 {
		t.Fatalf("expected exactly 3 upserted rows (RXM excluded), got %d: %+v", len(upserter.rows), upserter.rows)
	}
	for _, r := range upserter.rows {
		if r.Algo == "RXM" {
			t.Errorf("did not expect an RXM row to be upserted after its fetch failed: %+v", r)
		}
	}
}

// Same-height polls still publish corrections and refresh the observation time.
func TestTick_AlreadyKnownHeightStillCallsUpsert(t *testing.T) {
	fetcher := templatesForAllAlgos()
	upserter := &fakeSnapshotUpserter{}
	poller := New(fetcher, upserter)
	now := time.Date(2026, 9, 1, 12, 0, 0, 0, time.UTC)
	poller.Now = func() time.Time { return now }
	if n, err := poller.Tick(t.Context()); err != nil || n != 4 {
		t.Fatalf("initial templates: inserted=%d, err=%v", n, err)
	}
	now = now.Add(time.Second)
	for _, response := range fetcher.resp {
		response.MinerData.TargetDifficulty = 222
		response.MinerData.Reward = 6000
	}
	if n, err := poller.Tick(t.Context()); err != nil || n != 0 {
		t.Fatalf("corrections: inserted=%d, err=%v", n, err)
	}
	if fetcher.calls != 8 || upserter.calls != 8 || len(upserter.rows) != 4 {
		t.Fatalf("got %d fetches, %d upserts and %d rows, want 8, 8 and 4", fetcher.calls, upserter.calls, len(upserter.rows))
	}
	for _, r := range upserter.rows {
		if r.TargetDifficulty != 222 || r.Reward != 6000 || !r.RecordedAt.Equal(now) {
			t.Errorf("stale template after correction: %+v", r)
		}
	}
}

// TestTick_UpsertErrorDoesNotBlockOtherAlgos proves that when one algo's
// UpsertTemplateDifficultySnapshot call fails, the other algos are still attempted in
// the same tick, and the first upsert error is returned.
func TestTick_UpsertErrorDoesNotBlockOtherAlgos(t *testing.T) {
	template := &tari_generated.NewBlockTemplateResponse{
		NewBlockTemplate: &tari_generated.NewBlockTemplate{
			Header: &tari_generated.NewBlockHeaderTemplate{PrevHash: make([]byte, 32), Height: 1000},
		},
		MinerData: &tari_generated.MinerData{TargetDifficulty: 111, Reward: 5000},
	}
	fetcher := &fakeFetcher{
		resp: map[tari_generated.PowAlgo_PowAlgos]*tari_generated.NewBlockTemplateResponse{
			tari_generated.PowAlgo_POW_ALGOS_RANDOMXM: template,
			tari_generated.PowAlgo_POW_ALGOS_SHA3X:    template,
			tari_generated.PowAlgo_POW_ALGOS_RANDOMXT: template,
			tari_generated.PowAlgo_POW_ALGOS_CUCKAROO: template,
		},
	}
	upserter := &fakeSnapshotUpserter{err: errors.New("boom: db unreachable")}
	poller := New(fetcher, upserter)

	n, err := poller.Tick(context.Background())
	if err == nil {
		t.Fatal("expected Tick to propagate the upsert error")
	}
	if n != 0 {
		t.Fatalf("expected 0 rows inserted when every upsert fails, got %d", n)
	}
	if upserter.calls != 4 {
		t.Fatalf("expected all 4 algos' upserts to still be attempted despite errors, got %d calls", upserter.calls)
	}
}

func templatesForAllAlgos() *fakeFetcher {
	f := &fakeFetcher{resp: map[tari_generated.PowAlgo_PowAlgos]*tari_generated.NewBlockTemplateResponse{}}
	for _, m := range algoMappings {
		f.resp[m.RPCAlgo] = &tari_generated.NewBlockTemplateResponse{
			NewBlockTemplate: &tari_generated.NewBlockTemplate{Header: &tari_generated.NewBlockHeaderTemplate{PrevHash: make([]byte, 32), Height: 1000}},
			MinerData:        &tari_generated.MinerData{TargetDifficulty: 111, Reward: 5000},
		}
	}
	return f
}

func TestTickRejectsMalformedTemplateAndKeepsOtherAlgorithms(t *testing.T) {
	const bad = tari_generated.PowAlgo_POW_ALGOS_SHA3X
	const other = tari_generated.PowAlgo_POW_ALGOS_CUCKAROO
	for _, tc := range []struct {
		name          string
		breakResponse func(*tari_generated.NewBlockTemplateResponse)
	}{
		{"no template", func(r *tari_generated.NewBlockTemplateResponse) { r.NewBlockTemplate = nil }},
		{"no header", func(r *tari_generated.NewBlockTemplateResponse) { r.NewBlockTemplate.Header = nil }},
		{"zero height", func(r *tari_generated.NewBlockTemplateResponse) { r.NewBlockTemplate.Header.Height = 0 }},
		{"height overflow", func(r *tari_generated.NewBlockTemplateResponse) { r.NewBlockTemplate.Header.Height = math.MaxInt64 + 1 }},
		{"short parent", func(r *tari_generated.NewBlockTemplateResponse) {
			r.NewBlockTemplate.Header.PrevHash = make([]byte, 31)
		}},
		{"long parent", func(r *tari_generated.NewBlockTemplateResponse) {
			r.NewBlockTemplate.Header.PrevHash = make([]byte, 33)
		}},
		{"no miner data", func(r *tari_generated.NewBlockTemplateResponse) { r.MinerData = nil }},
		{"zero target", func(r *tari_generated.NewBlockTemplateResponse) { r.MinerData.TargetDifficulty = 0 }},
		{"miner algorithm", func(r *tari_generated.NewBlockTemplateResponse) {
			r.MinerData.Algo = &tari_generated.PowAlgo{PowAlgo: other}
		}},
		{"header algorithm", func(r *tari_generated.NewBlockTemplateResponse) {
			r.NewBlockTemplate.Header.Pow = &tari_generated.ProofOfWork{PowAlgo: uint64(other)}
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := templatesForAllAlgos()
			tc.breakResponse(f.resp[bad])
			sink := &fakeSnapshotUpserter{}
			n, err := New(f, sink).Tick(t.Context())
			if err == nil || n != 3 || f.calls != 4 || sink.calls != 3 {
				t.Fatalf("got %d fetches, %d writes, %d inserts, err=%v", f.calls, sink.calls, n, err)
			}
			for _, r := range sink.rows {
				if r.Algo == "SHA3X" {
					t.Fatal("persisted a malformed template")
				}
			}
		})
	}
}

// Keep all changes to the scripted response on the polling goroutine.
type missingFirstTemplate struct{ *fakeFetcher }

func (f missingFirstTemplate) GetNewBlockTemplate(ctx context.Context, algo tari_generated.PowAlgo_PowAlgos) (*tari_generated.NewBlockTemplateResponse, error) {
	resp, err := f.fakeFetcher.GetNewBlockTemplate(ctx, algo)
	if algo == tari_generated.PowAlgo_POW_ALGOS_RANDOMXM && f.callsByAlgo[algo] == 1 {
		return nil, nil
	}
	return resp, err
}

func TestRunRetriesMissingTemplate(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := missingFirstTemplate{templatesForAllAlgos()}
		const algo = tari_generated.PowAlgo_POW_ALGOS_RANDOMXM
		sink := &fakeSnapshotUpserter{}
		p := New(f, sink)
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		done := make(chan error, 1)
		go func() { done <- p.Run(ctx, time.Second) }()
		// Three valid results on the first tick, all four on the second.
		time.Sleep(1500 * time.Millisecond)
		cancel()
		if err := <-done; !errors.Is(err, context.Canceled) {
			t.Fatalf("Run: %v", err)
		}
		if len(sink.rows) != 4 || sink.calls != 7 || f.callsByAlgo[algo] != 2 {
			t.Fatalf("recovery: got %d rows, %d writes and %d RXM attempts", len(sink.rows), sink.calls, f.callsByAlgo[algo])
		}
	})
}

func TestRun_TicksUntilContextCancelled(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		fetcher := templatesForAllAlgos()
		upserter := &fakeSnapshotUpserter{}
		poller := New(fetcher, upserter)
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		done := make(chan error, 1)
		go func() { done <- poller.Run(ctx, 10*time.Millisecond) }()

		// Virtual time advances only when Run blocks. Expect the immediate
		// tick and two scheduled ticks before cancellation between polls.
		time.Sleep(25 * time.Millisecond)
		cancel()
		synctest.Wait()
		select {
		case err := <-done:
			if !errors.Is(err, context.Canceled) {
				t.Fatalf("expected Run to return context.Canceled, got %v", err)
			}
		default:
			t.Fatal("Run did not stop on cancellation")
		}
		for _, m := range algoMappings {
			if got := fetcher.callsByAlgo[m.RPCAlgo]; got != 3 {
				t.Errorf("%s fetched %d times, want 3", m.Algo, got)
			}
		}
		if upserter.calls != 3*len(algoMappings) || len(upserter.rows) != len(algoMappings) {
			t.Fatalf("got %d upserts and %d distinct rows, want three ticks at one height per algorithm", upserter.calls, len(upserter.rows))
		}
	})
}

// A slow or unavailable algorithm can consume several seconds. Each row
// should describe when that algorithm's response became available.
func TestTickTimestampsEachSuccessfulResponse(t *testing.T) {
	start := time.Date(2026, 9, 1, 12, 0, 0, 0, time.UTC)
	f := templatesForAllAlgos()
	sink := &fakeSnapshotUpserter{}
	p := New(f, sink)
	p.Now = func() time.Time { return start.Add(time.Duration(f.calls) * 4 * time.Second) }
	if _, err := p.Tick(t.Context()); err != nil {
		t.Fatal(err)
	}
	if len(sink.rows) != 4 {
		t.Fatalf("got %d snapshots", len(sink.rows))
	}
	for i, r := range sink.rows {
		want := start.Add(time.Duration(i+1) * 4 * time.Second)
		if !r.RecordedAt.Equal(want) {
			t.Errorf("%s observation at %v, want %v", r.Algo, r.RecordedAt, want)
		}
	}
}
