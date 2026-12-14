// Package chartrender renders bounded PNGs for explorer reports. Height buckets
// are discrete, so each stacked area is constant over its bucket. Time series
// connect consecutive observations only. Missing samples never become zeros.
package chartrender

import (
	"bytes"
	"fmt"
	"image"
	"image/color"
	"image/draw"
	"image/png"
	"math"
	"slices"
	"sort"
	"strconv"
	"sync"

	"golang.org/x/image/font"
	"golang.org/x/image/font/gofont/goregular"
	"golang.org/x/image/font/opentype"
	"golang.org/x/image/math/fixed"
	"golang.org/x/image/vector"
)

const (
	DefaultWidth  = 960
	DefaultHeight = 400
	MaxPoints     = 1000
	panelHeight   = 192
	left          = 132
	right         = 36
)

// Point.Series holds observed values. An absent key is unavailable. Exact
// preserves integer amounts for numeric tables before rounding to chart pixels.
type Point struct {
	X      float64
	Series map[string]float64
	Exact  map[string]uint64
}

var (
	background = color.RGBA{15, 18, 25, 255}
	plot       = color.RGBA{24, 29, 39, 255}
	grid       = color.RGBA{56, 65, 84, 255}
	label      = color.RGBA{190, 202, 221, 255}
	heading    = color.RGBA{242, 246, 255, 255}
	palette    = []color.RGBA{
		{124, 199, 255, 255}, {127, 243, 170, 255}, {255, 180, 108, 255}, {248, 129, 155, 255},
		{202, 150, 255, 255}, {255, 220, 98, 255}, {101, 218, 215, 255}, {182, 189, 206, 255},
		{247, 145, 226, 255}, {151, 150, 255, 255},
	}
	// Font data is immutable. Faces cache glyphs and must be private to each render.
	typeface = sync.OnceValues(func() (*opentype.Font, error) { return opentype.Parse(goregular.TTF) })
)

type canvas struct {
	*image.RGBA
	face font.Face
}

func (c canvas) fill(rect image.Rectangle, ink color.RGBA) {
	draw.Draw(c.RGBA, rect, image.NewUniform(ink), image.Point{}, draw.Src)
}

func (c canvas) text(x, y, width int, s string, ink color.RGBA) {
	d := font.Drawer{Dst: c.RGBA, Src: image.NewUniform(ink), Face: c.face, Dot: fixed.P(x, y)}
	if d.MeasureString(s).Ceil() > width {
		rs := []rune(s)
		n := sort.Search(len(rs), func(n int) bool { return d.MeasureString(string(rs[:n+1])+"…").Ceil() > width })
		s = string(rs[:n]) + "…"
	}
	d.DrawString(s)
}

func (c canvas) drawTicks(rect image.Rectangle, points []Point, format func(float64) string, stack bool) {
	if len(points) == 0 {
		return
	}
	// Keep space for the final label, measuring its actual width since the
	// inputs range from short block heights to microsecond timestamps.
	tick := func(i int) (int, int, string) {
		x := xPixel(rect, points, i, stack)
		s := format(points[i].X)
		w := font.MeasureString(c.face, s).Ceil()
		return min(x-w/2, c.Bounds().Max.X-w-10), w, s
	}
	end, _, _ := tick(len(points) - 1)
	last := -1000
	for i := range points {
		start, w, s := tick(i)
		if start < last+15 || i < len(points)-1 && start+w+15 > end {
			continue
		}
		c.text(start, rect.Max.Y+24, w, s, label)
		last = start + w
	}
}

func xPixel(r image.Rectangle, points []Point, i int, stack bool) int {
	if stack {
		return r.Min.X + (2*i+1)*r.Dx()/(2*len(points))
	}
	low, high := points[0].X, points[len(points)-1].X
	if high == low {
		return r.Min.X + r.Dx()/2
	}
	return r.Min.X + int(math.Round((points[i].X-low)/(high-low)*float64(r.Dx())))
}

func (c canvas) axes(r image.Rectangle, lo, hi float64) func(float64) int {
	c.fill(r, plot)
	switch {
	case hi == 0 && lo == 0:
		hi = 1
	case hi == lo:
		pad := max(math.Abs(lo)*0.05, 1)
		lo, hi = lo-pad, hi+pad
	case hi-lo < math.Abs(hi)*0.00001:
		// Keep ticks distinct at seven significant digits when values
		// fluctuate by less than one part in 100,000.
		pad := math.Abs(hi) * 0.000005
		lo, hi = lo-pad, hi+pad
	}
	for i := 0; i <= 4; i++ {
		y := r.Max.Y - r.Dy()*i/4
		c.fill(image.Rect(r.Min.X, y, r.Max.X, y+1), grid)
		s := strconv.FormatFloat(lo+(hi-lo)*float64(i)/4, 'g', 7, 64)
		c.text(14, y+5, left-18, s, label)
	}
	return func(v float64) int { return r.Max.Y - int(math.Round((v-lo)/(hi-lo)*float64(r.Dy()))) }
}

// LinePanelChart aligns independent y scales on one x axis. Each panel has
// a fixed heading and plot rectangle, including when its series has no data.
func LinePanelChart(points []Point, names []string, title, xLabel string, formatX func(float64) string) ([]byte, error) {
	return render(points, names, title, xLabel, "", formatX, false, true)
}

func LineChart(points []Point, names []string, title, xLabel, yLabel string) ([]byte, error) {
	return render(points, names, title, xLabel, yLabel, nil, false, false)
}

func StackedAreaChart(points []Point, names []string, title, xLabel, yLabel string) ([]byte, error) {
	return render(points, names, title, xLabel, yLabel, nil, true, false)
}

func render(points []Point, names []string, title, xLabel, yLabel string, formatX func(float64) string, stack, panels bool) ([]byte, error) {
	if len(points) > MaxPoints || len(names) > len(palette) || len(points) > 0 && len(names) == 0 {
		return nil, fmt.Errorf("chart: invalid dimensions (%d points, %d series)", len(points), len(names))
	}
	for _, p := range points {
		if !finite(p.X) {
			return nil, fmt.Errorf("chart: invalid x coordinate")
		}
		for _, v := range p.Series {
			if !finite(v) || stack && v < 0 {
				return nil, fmt.Errorf("chart: invalid series value")
			}
		}
	}
	points = slices.Clone(points)
	sort.SliceStable(points, func(i, j int) bool { return points[i].X < points[j].X })
	if formatX == nil {
		formatX = func(x float64) string { return strconv.FormatFloat(x, 'f', 0, 64) }
	}
	width, height := max(DefaultWidth, len(points)+left+right), DefaultHeight
	if panels {
		height = max(height, 100+panelHeight*len(names))
	}
	f, err := typeface()
	if err != nil {
		return nil, err
	}
	face, err := opentype.NewFace(f, &opentype.FaceOptions{Size: 14, DPI: 72, Hinting: font.HintingFull})
	if err != nil {
		return nil, err
	}
	defer face.Close()
	c := canvas{image.NewRGBA(image.Rect(0, 0, width, height)), face}
	c.fill(c.Bounds(), background)
	c.text(14, 26, width-32, title, heading)
	switch {
	case len(points) == 0:
		c.text(left, height/2, width-left, "No observations in this range", label)
	case panels:
		for i, name := range names {
			top := 44 + i*panelHeight
			c.text(14, top+12, width-28, name, palette[i])
			r := image.Rect(left, top+30, width-right, top+panelHeight-12)
			c.lines(r, points, []string{name}, i)
			if i == len(names)-1 {
				c.drawTicks(r, points, formatX, false)
			}
		}
	default:
		const cols = 4
		cell := (width - 28) / cols
		for i, name := range names {
			x, y := 14+(i%cols)*cell, 52+i/cols*22
			c.fill(image.Rect(x, y-10, x+11, y+1), palette[i])
			c.text(x+18, y, cell-24, name, label)
		}
		top := 52 + (len(names)+cols-1)/cols*22
		c.text(14, top+6, left-20, yLabel, heading)
		r := image.Rect(left, top+25, width-right, height-64)
		if stack {
			c.stack(r, points, names)
		} else {
			c.lines(r, points, names, 0)
		}
		c.drawTicks(r, points, formatX, stack)
	}
	if len(points) > 0 {
		c.text(left, height-12, width-left, xLabel, label)
	}
	var buf bytes.Buffer
	if err := (&png.Encoder{CompressionLevel: png.BestSpeed}).Encode(&buf, c.RGBA); err != nil {
		return nil, err
	}
	return buf.Bytes(), nil
}

func finite(v float64) bool { return !math.IsNaN(v) && !math.IsInf(v, 0) }

// Draw each band directly against an explicit zero baseline. A partial
// stack has no reliable total, so reserve the bucket and leave it blank.
func (c canvas) stack(r image.Rectangle, points []Point, names []string) {
	high := 0.0
	complete := make([]bool, len(points))
	for i, p := range points {
		sum := 0.0
		complete[i] = true
		for _, name := range names {
			v, ok := p.Series[name]
			if !ok {
				complete[i] = false
				break
			}
			sum += v
		}
		if complete[i] {
			high = max(high, sum)
		}
	}
	if !slices.Contains(complete, true) {
		c.fill(r, plot)
		c.text(r.Min.X+20, r.Min.Y+r.Dy()/2, r.Dx()-40, "No complete buckets", label)
		return
	}
	y := c.axes(r, 0, high)
	for i, p := range points {
		x0, x1 := r.Min.X+r.Dx()*i/len(points), r.Min.X+r.Dx()*(i+1)/len(points)
		if !complete[i] {
			continue
		}
		level := 0.0
		for j, name := range names {
			next := level + p.Series[name]
			c.fill(image.Rect(x0, y(next), x1, y(level)), palette[j])
			level = next
		}
		if level == 0 {
			// A measured zero has a visible baseline. Missing data leaves a gap.
			c.fill(image.Rect(x0, r.Max.Y-1, x1, r.Max.Y+1), label)
		}
	}
}

// Stroke short quadrilaterals in a bounded raster. Isolated observations
// have their own markers. A missing key terminates the current segment.
func (c canvas) lines(r image.Rectangle, points []Point, names []string, offset int) {
	lo, hi := math.Inf(1), math.Inf(-1)
	for _, p := range points {
		for _, name := range names {
			if v, ok := p.Series[name]; ok {
				lo = min(lo, v)
				hi = max(hi, v)
			}
		}
	}
	if lo > hi {
		c.fill(r, plot)
		c.text(r.Min.X+20, r.Min.Y+r.Dy()/2, r.Dx()-40, "No observations", label)
		return
	}
	y := c.axes(r, lo, hi)
	for j, name := range names {
		ink := palette[j+offset]
		bounds := r.Inset(-4)
		path := vector.NewRasterizer(bounds.Dx(), bounds.Dy())
		var prev image.Point
		connected := false
		for i, p := range points {
			v, ok := p.Series[name]
			if !ok {
				connected = false
				continue
			}
			pt := image.Pt(xPixel(r, points, i, false), y(v))
			if connected && prev != pt {
				a, b := prev.Sub(bounds.Min), pt.Sub(bounds.Min)
				d := b.Sub(a)
				length := math.Hypot(float64(d.X), float64(d.Y))
				nx, ny := float32(-float64(d.Y)/length), float32(float64(d.X)/length)
				path.MoveTo(float32(a.X)+nx, float32(a.Y)+ny)
				path.LineTo(float32(b.X)+nx, float32(b.Y)+ny)
				path.LineTo(float32(b.X)-nx, float32(b.Y)-ny)
				path.LineTo(float32(a.X)-nx, float32(a.Y)-ny)
				path.ClosePath()
			}
			if len(points) < 80 || !connected {
				c.fill(image.Rect(pt.X-3, pt.Y-3, pt.X+3, pt.Y+3), ink)
			}
			prev, connected = pt, true
		}
		path.Draw(c.RGBA, bounds, image.NewUniform(ink), image.Point{})
	}
}
