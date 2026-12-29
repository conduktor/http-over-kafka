// Package telemetry provides zero-dependency Prometheus metrics exposition
// (text/plain; version=0.0.4) and W3C Trace Context + OTLP/HTTP JSON span
// export using only the Go standard library.
package telemetry

import (
	"bytes"
	"fmt"
	"io"
	"math"
	"net/http"
	"slices"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

const contentTypePrometheus = "text/plain; version=0.0.4; charset=utf-8"

// DefaultLatencyBuckets are standard HTTP/RPC latency histogram bounds in seconds.
var DefaultLatencyBuckets = []float64{
	0.001, 0.0025, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10,
}

// Labels identifies one series within a metric family. Keep label values
// static or bounded.
type Labels map[string]string

// Registry holds Prometheus metric families and serves them over HTTP.
type Registry struct {
	mu         sync.RWMutex
	counters   map[string]*CounterVec
	gauges     map[string]*GaugeVec
	histograms map[string]*HistogramVec
}

// NewRegistry creates an isolated Prometheus metric registry.
func NewRegistry() *Registry {
	return &Registry{
		counters:   map[string]*CounterVec{},
		gauges:     map[string]*GaugeVec{},
		histograms: map[string]*HistogramVec{},
	}
}

var defaultRegistry = NewRegistry()

// DefaultRegistry returns the process-wide metric registry shared by HOK components.
func DefaultRegistry() *Registry { return defaultRegistry }

// DefaultHandler returns an http.Handler serving DefaultRegistry() in
// Prometheus text format 0.0.4, suitable for mounting at "GET /metrics".
func DefaultHandler() http.Handler { return defaultRegistry.Handler() }

// RegisterCounter registers or retrieves a counter family on DefaultRegistry.
func RegisterCounter(name, help string) *CounterVec { return defaultRegistry.Counter(name, help) }

// RegisterGauge registers or retrieves a gauge family on DefaultRegistry.
func RegisterGauge(name, help string) *GaugeVec { return defaultRegistry.Gauge(name, help) }

// RegisterHistogram registers or retrieves a histogram family on DefaultRegistry.
func RegisterHistogram(name, help string, buckets []float64) *HistogramVec {
	return defaultRegistry.Histogram(name, help, buckets)
}

// Counter registers or returns an existing counter family with name.
func (r *Registry) Counter(name, help string) *CounterVec {
	r.mu.RLock()
	if c, ok := r.counters[name]; ok {
		r.mu.RUnlock()
		return c
	}
	r.mu.RUnlock()

	r.mu.Lock()
	defer r.mu.Unlock()
	if c, ok := r.counters[name]; ok {
		return c
	}
	c := &CounterVec{name: name, help: help, series: map[string]*Counter{}}
	r.counters[name] = c
	return c
}

// Gauge registers or returns an existing gauge family with name.
func (r *Registry) Gauge(name, help string) *GaugeVec {
	r.mu.RLock()
	if g, ok := r.gauges[name]; ok {
		r.mu.RUnlock()
		return g
	}
	r.mu.RUnlock()

	r.mu.Lock()
	defer r.mu.Unlock()
	if g, ok := r.gauges[name]; ok {
		return g
	}
	g := &GaugeVec{name: name, help: help, series: map[string]*gaugeSeries{}}
	r.gauges[name] = g
	return g
}

// Histogram registers or returns an existing histogram family with name.
// When buckets is empty, DefaultLatencyBuckets is used.
func (r *Registry) Histogram(name, help string, buckets []float64) *HistogramVec {
	r.mu.RLock()
	if h, ok := r.histograms[name]; ok {
		r.mu.RUnlock()
		return h
	}
	r.mu.RUnlock()

	bounds := slices.Clone(buckets)
	if len(bounds) == 0 {
		bounds = slices.Clone(DefaultLatencyBuckets)
	}
	slices.Sort(bounds)
	bounds = slices.Compact(bounds)

	r.mu.Lock()
	defer r.mu.Unlock()
	if h, ok := r.histograms[name]; ok {
		return h
	}
	leStrings := make([]string, len(bounds))
	for i, b := range bounds {
		leStrings[i] = formatFloat(b)
	}
	h := &HistogramVec{
		name:      name,
		help:      help,
		bounds:    bounds,
		leStrings: leStrings,
		series:    map[string]*Histogram{},
	}
	r.histograms[name] = h
	return h
}

// Handler returns an http.Handler serving GET /metrics in Prometheus 0.0.4 text format.
func (r *Registry) Handler() http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		if req.Method != http.MethodGet && req.Method != http.MethodHead {
			w.Header().Set("Allow", "GET, HEAD")
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
			return
		}
		var buf bytes.Buffer
		r.WritePrometheus(&buf)
		w.Header().Set("Content-Type", contentTypePrometheus)
		w.WriteHeader(http.StatusOK)
		if req.Method != http.MethodHead {
			_, _ = w.Write(buf.Bytes())
		}
	})
}

// WritePrometheus writes all registered metrics in deterministic name and label order.
func (r *Registry) WritePrometheus(w io.Writer) {
	type family struct {
		name  string
		write func(io.Writer)
	}
	r.mu.RLock()
	families := make([]family, 0, len(r.counters)+len(r.gauges)+len(r.histograms))
	for name, c := range r.counters {
		families = append(families, family{name: name, write: c.write})
	}
	for name, g := range r.gauges {
		families = append(families, family{name: name, write: g.write})
	}
	for name, h := range r.histograms {
		families = append(families, family{name: name, write: h.write})
	}
	r.mu.RUnlock()

	slices.SortFunc(families, func(a, b family) int { return strings.Compare(a.name, b.name) })
	for _, f := range families {
		f.write(w)
	}
}

// --- Counter ---

// Counter is a monotonically increasing uint64 series bound to one label set.
type Counter struct {
	labels string
	val    atomic.Uint64
}

// Inc increments the counter by 1.
func (c *Counter) Inc() { c.val.Add(1) }

// Add increments the counter by delta.
func (c *Counter) Add(delta uint64) { c.val.Add(delta) }

// Value returns the current counter value.
func (c *Counter) Value() uint64 { return c.val.Load() }

// CounterVec groups counters sharing a metric name across bounded label sets.
type CounterVec struct {
	name   string
	help   string
	mu     sync.RWMutex
	series map[string]*Counter
}

// With returns the Counter bound to labels, creating it if needed.
func (cv *CounterVec) With(labels Labels) *Counter {
	key := canonicalLabels(labels)
	cv.mu.RLock()
	if c, ok := cv.series[key]; ok {
		cv.mu.RUnlock()
		return c
	}
	cv.mu.RUnlock()

	cv.mu.Lock()
	defer cv.mu.Unlock()
	if c, ok := cv.series[key]; ok {
		return c
	}
	c := &Counter{labels: key}
	cv.series[key] = c
	return c
}

// Inc increments the counter for labels by 1.
func (cv *CounterVec) Inc(labels Labels) { cv.With(labels).Inc() }

// Add increments the counter for labels by delta.
func (cv *CounterVec) Add(labels Labels, delta uint64) { cv.With(labels).Add(delta) }

func (cv *CounterVec) write(w io.Writer) {
	cv.mu.RLock()
	keys := make([]string, 0, len(cv.series))
	snap := make(map[string]uint64, len(cv.series))
	for k, c := range cv.series {
		keys = append(keys, k)
		snap[k] = c.val.Load()
	}
	cv.mu.RUnlock()

	writeHeader(w, cv.name, cv.help, "counter")
	slices.Sort(keys)
	for _, k := range keys {
		if k == "" {
			fmt.Fprintf(w, "%s %d\n", cv.name, snap[k])
		} else {
			fmt.Fprintf(w, "%s{%s} %d\n", cv.name, k, snap[k])
		}
	}
}

// --- Gauge ---

type gaugeSeries struct {
	labels  string
	hasVal  atomic.Bool
	valBits atomic.Uint64

	mu     sync.Mutex
	nextID uint64
	funcs  map[uint64]func() float64
}

func (gs *gaugeSeries) sample() (float64, bool) {
	gs.mu.Lock()
	fns := make([]func() float64, 0, len(gs.funcs))
	for _, fn := range gs.funcs {
		fns = append(fns, fn)
	}
	gs.mu.Unlock()

	hasStatic := gs.hasVal.Load()
	if !hasStatic && len(fns) == 0 {
		return 0, false
	}
	var sum float64
	if hasStatic {
		sum = math.Float64frombits(gs.valBits.Load())
	}
	for _, fn := range fns {
		sum += fn()
	}
	return sum, true
}

// GaugeVec groups gauges sharing a metric name across bounded label sets.
// Each label set supports direct Set values and/or dynamic callback functions.
type GaugeVec struct {
	name   string
	help   string
	mu     sync.RWMutex
	series map[string]*gaugeSeries
}

func (gv *GaugeVec) getOrCreate(labels Labels) *gaugeSeries {
	key := canonicalLabels(labels)
	gv.mu.RLock()
	if gs, ok := gv.series[key]; ok {
		gv.mu.RUnlock()
		return gs
	}
	gv.mu.RUnlock()

	gv.mu.Lock()
	defer gv.mu.Unlock()
	if gs, ok := gv.series[key]; ok {
		return gs
	}
	gs := &gaugeSeries{labels: key, funcs: map[uint64]func() float64{}}
	gv.series[key] = gs
	return gs
}

// Set stores a static float64 value for labels.
func (gv *GaugeVec) Set(labels Labels, val float64) {
	gs := gv.getOrCreate(labels)
	gs.valBits.Store(math.Float64bits(val))
	gs.hasVal.Store(true)
}

// Func registers a callback evaluated on each scrape for labels and returns an
// idempotent unregister function. If multiple active instances register a
// callback for the same label set (e.g. in-process bridge replicas), their
// values are summed until unregistered.
func (gv *GaugeVec) Func(labels Labels, fn func() float64) (unregister func()) {
	if fn == nil {
		return func() {}
	}
	gs := gv.getOrCreate(labels)
	gs.mu.Lock()
	gs.nextID++
	id := gs.nextID
	gs.funcs[id] = fn
	gs.mu.Unlock()

	var once sync.Once
	return func() {
		once.Do(func() {
			gs.mu.Lock()
			delete(gs.funcs, id)
			gs.mu.Unlock()
		})
	}
}

func (gv *GaugeVec) write(w io.Writer) {
	gv.mu.RLock()
	list := make([]*gaugeSeries, 0, len(gv.series))
	for _, gs := range gv.series {
		list = append(list, gs)
	}
	gv.mu.RUnlock()

	slices.SortFunc(list, func(a, b *gaugeSeries) int { return strings.Compare(a.labels, b.labels) })
	writeHeader(w, gv.name, gv.help, "gauge")
	for _, gs := range list {
		v, ok := gs.sample()
		if !ok {
			continue
		}
		if gs.labels == "" {
			fmt.Fprintf(w, "%s %s\n", gv.name, formatFloat(v))
		} else {
			fmt.Fprintf(w, "%s{%s} %s\n", gv.name, gs.labels, formatFloat(v))
		}
	}
}

// --- Histogram ---

// Histogram records observations across fixed latency bounds without locks.
type Histogram struct {
	labels string
	bounds []float64
	// slots holds non-cumulative counts per bucket; slots[len(bounds)] is +Inf overflow.
	// Computing cumulative counts from non-cumulative slots guarantees monotonic
	// buckets at scrape time even under concurrent lock-free observations.
	slots   []atomic.Uint64
	sumBits atomic.Uint64
}

// Observe records v (e.g. seconds) in the histogram.
func (h *Histogram) Observe(v float64) {
	if math.IsNaN(v) {
		return
	}
	idx := sort.SearchFloat64s(h.bounds, v)
	h.slots[idx].Add(1)
	for {
		old := h.sumBits.Load()
		next := math.Float64bits(math.Float64frombits(old) + v)
		if h.sumBits.CompareAndSwap(old, next) {
			return
		}
	}
}

// ObserveDuration records d in seconds.
func (h *Histogram) ObserveDuration(d time.Duration) {
	h.Observe(d.Seconds())
}

// HistogramVec groups histograms sharing a metric name and bucket bounds.
type HistogramVec struct {
	name      string
	help      string
	bounds    []float64
	leStrings []string
	mu        sync.RWMutex
	series    map[string]*Histogram
}

// With returns the Histogram bound to labels, creating it if needed.
func (hv *HistogramVec) With(labels Labels) *Histogram {
	key := canonicalLabels(labels)
	hv.mu.RLock()
	if h, ok := hv.series[key]; ok {
		hv.mu.RUnlock()
		return h
	}
	hv.mu.RUnlock()

	hv.mu.Lock()
	defer hv.mu.Unlock()
	if h, ok := hv.series[key]; ok {
		return h
	}
	h := &Histogram{
		labels: key,
		bounds: hv.bounds,
		slots:  make([]atomic.Uint64, len(hv.bounds)+1),
	}
	hv.series[key] = h
	return h
}

// Observe records val in the histogram for labels.
func (hv *HistogramVec) Observe(labels Labels, val float64) {
	hv.With(labels).Observe(val)
}

// ObserveDuration records d in seconds in the histogram for labels.
func (hv *HistogramVec) ObserveDuration(labels Labels, d time.Duration) {
	hv.With(labels).ObserveDuration(d)
}

func (hv *HistogramVec) write(w io.Writer) {
	hv.mu.RLock()
	list := make([]*Histogram, 0, len(hv.series))
	for _, h := range hv.series {
		list = append(list, h)
	}
	hv.mu.RUnlock()

	slices.SortFunc(list, func(a, b *Histogram) int { return strings.Compare(a.labels, b.labels) })
	writeHeader(w, hv.name, hv.help, "histogram")
	for _, h := range list {
		sum := math.Float64frombits(h.sumBits.Load())
		var cum uint64
		prefix := ""
		if h.labels != "" {
			prefix = h.labels + ","
		}
		for i, le := range hv.leStrings {
			cum += h.slots[i].Load()
			fmt.Fprintf(w, "%s_bucket{%sle=%q} %d\n", hv.name, prefix, le, cum)
		}
		cum += h.slots[len(hv.bounds)].Load()
		fmt.Fprintf(w, "%s_bucket{%sle=\"+Inf\"} %d\n", hv.name, prefix, cum)
		if h.labels == "" {
			fmt.Fprintf(w, "%s_sum %s\n", hv.name, formatFloat(sum))
			fmt.Fprintf(w, "%s_count %d\n", hv.name, cum)
		} else {
			fmt.Fprintf(w, "%s_sum{%s} %s\n", hv.name, h.labels, formatFloat(sum))
			fmt.Fprintf(w, "%s_count{%s} %d\n", hv.name, h.labels, cum)
		}
	}
}

// --- Formatting helpers ---

func writeHeader(w io.Writer, name, help, typ string) {
	if help != "" {
		fmt.Fprintf(w, "# HELP %s %s\n", name, escapeHelp(help))
	}
	fmt.Fprintf(w, "# TYPE %s %s\n", name, typ)
}

var (
	helpReplacer       = strings.NewReplacer(`\`, `\\`, "\n", `\n`)
	labelValueReplacer = strings.NewReplacer(`\`, `\\`, `"`, `\"`, "\n", `\n`)
)

func canonicalLabels(m Labels) string {
	n := len(m)
	if n == 0 {
		return ""
	}
	if n == 1 {
		for k, v := range m {
			ev := escapeLabelValue(v)
			var b strings.Builder
			b.Grow(len(k) + len(ev) + 3)
			b.WriteString(k)
			b.WriteString(`="`)
			b.WriteString(ev)
			b.WriteByte('"')
			return b.String()
		}
	}
	var stackKeys [8]string
	var keys []string
	if n <= len(stackKeys) {
		keys = stackKeys[:0]
	} else {
		keys = make([]string, 0, n)
	}
	totalLen := n - 1
	for k, v := range m {
		keys = append(keys, k)
		totalLen += len(k) + len(v) + 3
	}
	if len(keys) <= 8 {
		for i := 1; i < len(keys); i++ {
			cur := keys[i]
			j := i - 1
			for j >= 0 && keys[j] > cur {
				keys[j+1] = keys[j]
				j--
			}
			keys[j+1] = cur
		}
	} else {
		slices.Sort(keys)
	}
	var b strings.Builder
	b.Grow(totalLen)
	for i, k := range keys {
		if i > 0 {
			b.WriteByte(',')
		}
		b.WriteString(k)
		b.WriteString(`="`)
		b.WriteString(escapeLabelValue(m[k]))
		b.WriteByte('"')
	}
	return b.String()
}

func escapeHelp(s string) string {
	if !strings.ContainsAny(s, "\\\n") {
		return s
	}
	return helpReplacer.Replace(s)
}

func escapeLabelValue(s string) string {
	if !strings.ContainsAny(s, "\\\"\n") {
		return s
	}
	return labelValueReplacer.Replace(s)
}

func formatFloat(v float64) string {
	switch {
	case math.IsNaN(v):
		return "NaN"
	case math.IsInf(v, 1):
		return "+Inf"
	case math.IsInf(v, -1):
		return "-Inf"
	default:
		return strconv.FormatFloat(v, 'g', -1, 64)
	}
}
