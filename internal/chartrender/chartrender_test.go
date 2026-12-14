package chartrender

import (
	"bytes"
	"image"
	"image/color"
	"image/png"
	"math"
	"testing"
)

func decodePNG(t *testing.T, data []byte) image.Config {
	t.Helper()
	if len(data) == 0 {
		t.Fatalf("expected non-empty PNG bytes")
	}
	cfg, err := png.DecodeConfig(bytes.NewReader(data))
	if err != nil {
		t.Fatalf("png.DecodeConfig: %v (not a valid PNG)", err)
	}
	// Also fully decode to make sure the pixel data itself is well-formed, not just the
	// header.
	if _, err := png.Decode(bytes.NewReader(data)); err != nil {
		t.Fatalf("png.Decode: %v", err)
	}
	return cfg
}

func TestStackedAreaChart_ValidPNGWithExpectedDimensions(t *testing.T) {
	points := []Point{
		{X: 0, Series: map[string]float64{"RXM": 3, "RXT": 1, "C29": 0, "SHA3X": 2}},
		{X: 1000, Series: map[string]float64{"RXM": 5, "RXT": 0, "C29": 1, "SHA3X": 4}},
		{X: 2000, Series: map[string]float64{"RXM": 2, "RXT": 2, "C29": 2, "SHA3X": 2}},
	}
	seriesOrder := []string{"RXM", "RXT", "C29", "SHA3X"}

	data, err := StackedAreaChart(points, seriesOrder, "Algo Distribution", "height", "blocks")
	if err != nil {
		t.Fatalf("StackedAreaChart: %v", err)
	}

	cfg := decodePNG(t, data)
	if cfg.Width != DefaultWidth || cfg.Height != DefaultHeight {
		t.Errorf("dimensions = %dx%d, want %dx%d", cfg.Width, cfg.Height, DefaultWidth, DefaultHeight)
	}
}

func TestStackedAreaChart_NoSeries(t *testing.T) {
	points := []Point{{X: 0, Series: map[string]float64{"a": 1}}}
	if _, err := StackedAreaChart(points, nil, "t", "x", "y"); err == nil {
		t.Error("expected error for empty series order, got nil")
	}
}

func TestStackedAreaChart_UnsortedInputSortedByX(t *testing.T) {
	// Points intentionally out of X order - the function must sort internally rather
	// than assume caller ordering (DB results are already ordered, but this function
	// shouldn't silently produce a garbled chart if that assumption is ever violated).
	points := []Point{
		{X: 2000, Series: map[string]float64{"a": 1}},
		{X: 0, Series: map[string]float64{"a": 1}},
		{X: 1000, Series: map[string]float64{"a": 1}},
	}
	data, err := StackedAreaChart(points, []string{"a"}, "t", "x", "y")
	if err != nil {
		t.Fatalf("StackedAreaChart: %v", err)
	}
	decodePNG(t, data)
}

func TestLineChart_ValidPNGSingleSeries(t *testing.T) {
	points := []Point{
		{X: 0, Series: map[string]float64{"avg difficulty": 100}},
		{X: 1000, Series: map[string]float64{"avg difficulty": 150}},
		{X: 2000, Series: map[string]float64{"avg difficulty": 90}},
	}
	data, err := LineChart(points, []string{"avg difficulty"}, "Difficulty", "height", "difficulty")
	if err != nil {
		t.Fatalf("LineChart: %v", err)
	}
	cfg := decodePNG(t, data)
	if cfg.Width != DefaultWidth || cfg.Height != DefaultHeight {
		t.Errorf("dimensions = %dx%d, want %dx%d", cfg.Width, cfg.Height, DefaultWidth, DefaultHeight)
	}
}

func TestLineChart_MultiSeries(t *testing.T) {
	points := []Point{
		{X: 0, Series: map[string]float64{"a": 1, "b": 2}},
		{X: 1, Series: map[string]float64{"a": 3, "b": 1}},
	}
	data, err := LineChart(points, []string{"a", "b"}, "t", "x", "y")
	if err != nil {
		t.Fatalf("LineChart: %v", err)
	}
	decodePNG(t, data)
}

func TestLineChart_NoSeries(t *testing.T) {
	points := []Point{{X: 0, Series: map[string]float64{"a": 1}}}
	if _, err := LineChart(points, nil, "t", "x", "y"); err == nil {
		t.Error("expected error for empty series order, got nil")
	}
}

func TestStackedAreaChart_NoPoints_RendersPlaceholderNotError(t *testing.T) {
	data, err := StackedAreaChart(nil, []string{"a"}, "t", "x", "y")
	if err != nil {
		t.Fatalf("StackedAreaChart: expected no error for 0 points (placeholder path), got %v", err)
	}
	cfg := decodePNG(t, data)
	if cfg.Width != DefaultWidth || cfg.Height != DefaultHeight {
		t.Errorf("placeholder dimensions = %dx%d, want %dx%d", cfg.Width, cfg.Height, DefaultWidth, DefaultHeight)
	}
}

func TestStackedAreaChart_SinglePoint(t *testing.T) {
	points := []Point{{X: 500, Series: map[string]float64{"a": 3}}}
	data, err := StackedAreaChart(points, []string{"a"}, "t", "x", "y")
	if err != nil {
		t.Fatalf("StackedAreaChart: expected no error for 1 point, got %v", err)
	}
	decodePNG(t, data)
}

func TestStackedAreaChart_AllSameX(t *testing.T) {
	// Repeated heights must remain renderable.
	points := []Point{
		{X: 500, Series: map[string]float64{"a": 1}},
		{X: 500, Series: map[string]float64{"a": 2}},
	}
	data, err := StackedAreaChart(points, []string{"a"}, "t", "x", "y")
	if err != nil {
		t.Fatalf("StackedAreaChart: expected no error for all-same-X points, got %v", err)
	}
	decodePNG(t, data)
}

func TestStackedAreaChart_NoPointsAndNoSeries_RendersPlaceholderNotError(t *testing.T) {
	// Distinct from TestStackedAreaChart_NoPoints_RendersPlaceholderNotError (which
	// passes a non-empty seriesOrder) and TestStackedAreaChart_NoSeries_StillErrors
	// (which passes non-empty points): when there is genuinely nothing at all - e.g.
	// internal/analysis.PoolShare's height range matched zero DB rows, so both points
	// and seriesOrder came back empty - this must render the placeholder, not error.
	data, err := StackedAreaChart(nil, nil, "t", "x", "y")
	if err != nil {
		t.Fatalf("StackedAreaChart: expected no error for 0 points and 0 series (placeholder path), got %v", err)
	}
	decodePNG(t, data)
}

func TestStackedAreaChart_NoSeries_StillErrors(t *testing.T) {
	// Unrelated to the <2-distinct-X fix: no series names is still a caller
	// programming error, not a "not enough data" shape, and must still error.
	points := []Point{{X: 0, Series: map[string]float64{"a": 1}}}
	if _, err := StackedAreaChart(points, nil, "t", "x", "y"); err == nil {
		t.Error("expected error for empty series order, got nil")
	}
}

func TestLineChart_NoPoints_RendersPlaceholderNotError(t *testing.T) {
	data, err := LineChart(nil, []string{"a"}, "t", "x", "y")
	if err != nil {
		t.Fatalf("LineChart: expected no error for 0 points (placeholder path), got %v", err)
	}
	decodePNG(t, data)
}

func TestLineChart_SinglePoint(t *testing.T) {
	points := []Point{{X: 500, Series: map[string]float64{"avg difficulty": 42}}}
	data, err := LineChart(points, []string{"avg difficulty"}, "Difficulty", "height", "difficulty")
	if err != nil {
		t.Fatalf("LineChart: expected no error for 1 point, got %v", err)
	}
	decodePNG(t, data)
}

func TestLineChart_NoPointsAndNoSeries_RendersPlaceholderNotError(t *testing.T) {
	// Distinct from TestLineChart_NoPoints_RendersPlaceholderNotError (which passes a
	// non-empty seriesOrder) and TestLineChart_NoSeries_StillErrors (which passes
	// non-empty points): when there is genuinely nothing at all - e.g.
	// internal/analysis.PoolShare's height range matched zero DB rows, so both points
	// and seriesOrder came back empty - this must render the placeholder, not error.
	data, err := LineChart(nil, nil, "t", "x", "y")
	if err != nil {
		t.Fatalf("LineChart: expected no error for 0 points and 0 series (placeholder path), got %v", err)
	}
	decodePNG(t, data)
}

func TestLineChart_NoSeries_StillErrors(t *testing.T) {
	points := []Point{{X: 0, Series: map[string]float64{"a": 1}}}
	if _, err := LineChart(points, nil, "t", "x", "y"); err == nil {
		t.Error("expected error for empty series order, got nil")
	}
}

func pixels(t *testing.T, b []byte) image.Image {
	t.Helper()
	img, err := png.Decode(bytes.NewReader(b))
	if err != nil {
		t.Fatal(err)
	}
	return img
}
func TestStackStartsAtZeroAndReservesIncompleteBuckets(t *testing.T) {
	complete := map[string]float64{"A": 2, "B": 1, "C": 1}
	points := []Point{{X: 0, Series: complete}, {X: 1, Series: map[string]float64{"A": 2}}, {X: 2, Series: complete}}
	data, err := StackedAreaChart(points, []string{"A", "B", "C"}, "Pool share", "height", "blocks")
	if err != nil {
		t.Fatal(err)
	}
	img := pixels(t, data)
	// Independent scan of the actual pixels: A accounts for half the area.
	for _, x := range []int{220, 520, 800} {
		var bands [3]int
		for y := 90; y < 350; y++ {
			for i, ink := range palette[:3] {
				if img.At(x, y) == ink {
					bands[i]++
				}
			}
		}
		if x == 520 {
			if bands != [3]int{} {
				t.Errorf("incomplete bucket painted %v", bands)
			}
			continue
		}
		if bands[0] < 110 || math.Abs(float64(bands[0]-2*bands[1])) > 2 || math.Abs(float64(bands[1]-bands[2])) > 1 {
			t.Errorf("stack heights %v at x=%d", bands, x)
		}
	}
}

func TestPanelScalesAndSparseSamples(t *testing.T) {
	points := []Point{
		{X: 0, Series: map[string]float64{"a": 1e7, "b": 10, "c": 42}},
		{X: 1, Series: map[string]float64{"a": 3e7, "b": 30}},
		{X: 2, Series: map[string]float64{"a": 1.5e7, "b": 15, "c": 48}},
	}
	imgData, err := LinePanelChart(points, []string{"a", "b", "c", "d"}, "Target", "height", nil)
	if err != nil {
		t.Fatal(err)
	}
	img := pixels(t, imgData)
	for i, ink := range palette[:4] {
		top := 44 + i*panelHeight
		low, high := panelHeight, -1
		for x := left - 3; x < DefaultWidth-right+3; x++ {
			for y := 20; y < panelHeight; y++ {
				if color.RGBAModel.Convert(img.At(x, y+top)) != ink {
					continue
				}
				low, high = min(low, y), max(high, y)
				if i == 2 && x > left+4 && x < DefaultWidth-right-4 {
					t.Fatalf("line crosses missing bucket at x=%d", x)
				}
			}
		}
		if i == 3 && high != -1 {
			t.Error("empty series has a line")
		}
		if i < 3 && high-low < 140 {
			t.Errorf("series %d occupies only %d rows", i, high-low)
		}
	}
}

func TestRejectInvalidOrUnboundedData(t *testing.T) {
	for _, points := range [][]Point{
		make([]Point, MaxPoints+1),
		{{X: math.NaN()}},
		{{Series: map[string]float64{"a": math.Inf(1)}}},
		{{Series: map[string]float64{"a": -1}}},
	} {
		if _, err := StackedAreaChart(points, []string{"a"}, "title", "x", "y"); err == nil {
			t.Error("accepted invalid chart input")
		}
	}
}

func TestStackShowsObservedZero(t *testing.T) {
	points := []Point{{X: 0, Series: map[string]float64{"a": 0}}, {X: 1}, {X: 2, Series: map[string]float64{"a": 1}}}
	b, err := StackedAreaChart(points, []string{"a"}, "Pool", "Height", "Blocks")
	if err != nil {
		t.Fatal(err)
	}
	img := pixels(t, b)
	if img.At(240, DefaultHeight-64) != label || img.At(540, DefaultHeight-64) != grid {
		t.Error("observed zero must differ from missing data")
	}
}

func TestConcurrentDenseRenders(t *testing.T) {
	points := make([]Point, MaxPoints)
	for i := range points {
		points[i] = Point{X: float64(i), Series: map[string]float64{"a": 1e12 + float64(i), "b": 0, "c": 42}}
	}
	for i := range 3 {
		t.Run(string(rune('a'+i)), func(t *testing.T) {
			t.Parallel()
			data, err := LinePanelChart(points, []string{"a", "b", "c", "d"}, "Dense", "Height", nil)
			if err != nil {
				t.Fatal(err)
			}
			cfg := decodePNG(t, data)
			if cfg.Width-left-right < MaxPoints {
				t.Errorf("unexpected width %d", cfg.Width)
			}
		})
	}
}
