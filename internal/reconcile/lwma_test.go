package reconcile

import (
	"math"
	"testing"
)

func TestRawLWMA(t *testing.T) {
	// v6.3.0 lwma_diff.rs, lwma_calculate (five gaps).
	var samples []targetSample
	for _, v := range []struct{ ts, base, want uint64 }{
		{60, 100, 0}, {120, 100, 100}, {180, 100, 100}, {240, 100, 100},
		{300, 100, 100}, {350, 105, 106}, {380, 128, 134}, {445, 123, 128},
		{515, 116, 119}, {615, 94, 93}, {975, 39, 35}, {976, 46, 38},
		{977, 55, 46}, {978, 75, 65}, {979, 148, 173},
	} {
		samples = append(samples, targetSample{v.ts, v.base, v.base})
		if got := rawLWMA(samples[max(0, len(samples)-6):], 60); got != v.want {
			t.Fatalf("timestamp %d: got %d, want %d", v.ts, got, v.want)
		}
	}
	const top = math.MaxUint64
	for _, tc := range []struct {
		name string
		rows []targetSample
		want uint64
	}{
		{"long gaps", []targetSample{{60, 100, 100}, {10_000_000, 100, 100}, {20_000_000, 16, 16}}, 9},
		{"overflowing delta", []targetSample{{0, 1, 1}, {top, 600, 600}}, 100},
		{"timestamp repair impossible", []targetSample{{top, 1, 1}, {top, 600, 600}}, 0},
		{"regression and truncated mean", []targetSample{{100, 1, 1}, {90, 99, 99}, {101, 100, 100}, {104, 102, 102}}, 4000},
		{"fractional effective modifiers", []targetSample{{0, 1, 1}, {8, 9, 41}, {15, 15, 39}}, 303},
		{"maximum modifier", []targetSample{{1, 1, 1}, {3, 1, 32}}, 960},
		{"saturating quotient", []targetSample{{1, 1, 1}, {2, top, top}}, top},
		{"wide sum", []targetSample{{0, 1, 1}, {60, top, top}, {120, top - 1, top - 1}}, top - 1},
		{"wide solve time product", []targetSample{{0, 1, 1}, {120, top / 2, top}, {200, top / 2, top}}, 11_866_567_552_442_150_692},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := rawLWMA(tc.rows, 60); got != tc.want {
				t.Fatalf("got %d, want %d", got, tc.want)
			}
		})
	}
}

func TestLWMAPublicPrefixes(t *testing.T) {
	// Observed header timestamps, wire IDs and targets starting at each
	// public genesis, including a MainNet timestamp regression at height 9.
	for network, prefix := range map[uint32][]struct{ timestamp, algorithm, want uint64 }{
		0: {
			{1746511200, 1, 0}, {1746512775, 0, 12_000_000}, {1746512785, 0, 12_000_000},
			{1746512862, 1, 4_500_000_000_000}, {1746512927, 0, 288_000_000}, {1746513181, 0, 367_346_938},
			{1746513186, 1, 4_500_000_000_000}, {1746513215, 1, 4_500_000_000_000}, {1746513258, 1, 4_500_000_000_000},
			{1746513106, 1, 4_601_619_088_197}, {1746513382, 0, 303_339_516}, {1746513389, 0, 313_124_661},
		},
		38: {
			{1746770400, 1, 0}, {1746794078, 1, 60_000_000}, {1746794082, 1, 60_000_000},
			{1746794091, 1, 60_000_000}, {1746794102, 1, 60_000_000}, {1746794112, 1, 82_004_555},
			{1746794117, 1, 118_529_284}, {1746794142, 1, 178_250_685}, {1746794145, 1, 213_988_884},
			{1746794172, 1, 313_159_916}, {1746794173, 1, 357_731_524}, {1746794202, 1, 511_029_245},
		},
	} {
		r := lwmaReplay{network: network}
		for height, v := range prefix {
			base, adjusted, err := r.predict(uint64(height), v.timestamp, v.algorithm)
			if err != nil || base != v.want || adjusted != v.want {
				t.Fatalf("network %d height %d: got %d/%d, want %d: %v", network, height, base, adjusted, v.want, err)
			}
		}
	}
}

func TestLWMARequiresValidPrefix(t *testing.T) {
	r := lwmaReplay{network: 0}
	for _, v := range []struct{ height, ts, algorithm uint64 }{
		{1, 1746511201, 1}, {0, 1746511200, 0}, {0, 1746511199, 1}, {0, 1746511200, 4},
	} {
		if _, _, err := r.predict(v.height, v.ts, v.algorithm); err == nil {
			t.Fatalf("accepted invalid genesis %+v", v)
		}
	}
	if _, _, err := r.predict(0, 1746511200, 1); err != nil {
		t.Fatal(err)
	}
	for _, v := range []struct{ height, algorithm uint64 }{{0, 1}, {2, 1}, {1, 2}} {
		if _, _, err := r.predict(v.height, 1746511201, v.algorithm); err == nil {
			t.Fatalf("accepted discontinuity or inactive algorithm %+v", v)
		}
	}
}

func TestLWMACutovers(t *testing.T) {
	for _, v := range []struct {
		network         uint32
		height, seconds uint64
		gaps            int
	}{
		{0, 14_999, 240, 90}, {0, 15_000, 360, 90}, {0, 94_999, 360, 90},
		{0, 95_000, 480, 90}, {0, 349_999, 480, 90}, {0, 350_000, 480, 45},
		{38, 859_999, 60, 90}, {38, 860_000, 60, 45}, {38, 884_000, 60, 45},
	} {
		if s, n := lwmaParameters(v.network, v.height); s != v.seconds || n != v.gaps {
			t.Fatalf("%+v: got interval %d, window %d", v, s, n)
		}
	}
	// A two-speed RXM history gives different answers on each side of
	// the window change. The Esmeralda cap also changes the next gap.
	for _, tc := range []struct {
		network                                    uint32
		height, seconds, want, adjusted, following uint64
	}{
		{0, 349_999, 480, 9_578_947, 9_578_947, 0},
		{0, 350_000, 480, 12_000_000, 12_000_000, 12_000_000},
		{38, 859_999, 60, 9_578_947, 9_578_947, 0},
		{38, 860_000, 60, 12_000_000, 60_000_000, 12_432_432},
	} {
		r := lwmaReplay{network: tc.network, next: tc.height, run: algoRun{last: 0, count: 5}}
		w := &r.windows[0]
		var ts uint64
		for i := range w.rows {
			if i > 0 && i <= 45 {
				ts += tc.seconds
			}
			ts += tc.seconds
			w.rows[i] = targetSample{ts, 12_000_000, 12_000_000}
			w.size++
		}
		base, adjusted, err := r.predict(tc.height, ts+tc.seconds, 0)
		if err != nil || base != tc.want || adjusted != tc.adjusted {
			t.Fatalf("%+v: got %d/%d: %v", tc, base, adjusted, err)
		}
		if tc.following != 0 {
			if next, _, err := r.predict(tc.height+1, ts+2*tc.seconds, 0); err != nil || next != tc.following {
				t.Fatalf("%+v: following target %d: %v", tc, next, err)
			}
		}
	}
}
