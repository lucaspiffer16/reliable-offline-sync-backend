// Package metrics implements a dependency-free, thread-safe metrics registry
// that renders the Prometheus text exposition format 0.0.4.
package metrics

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
)

const contentType = "text/plain; version=0.0.4; charset=utf-8"

// Registry owns a set of metric families and renders them in Prometheus text
// 0.0.4 format. Metric families are registered when created; observations are
// safe for concurrent use.
type Registry struct {
	mu       sync.Mutex
	families []family
}

type family interface {
	metricName() string
	writePrometheus(io.Writer) error
}

// NewRegistry creates an empty registry.
func NewRegistry() *Registry {
	return &Registry{}
}

func (r *Registry) add(f family) {
	r.mu.Lock()
	r.families = append(r.families, f)
	r.mu.Unlock()
}

// WritePrometheus writes all registered metric families in deterministic order.
func (r *Registry) WritePrometheus(w io.Writer) error {
	r.mu.Lock()
	families := append([]family(nil), r.families...)
	r.mu.Unlock()
	sort.Slice(families, func(i, j int) bool {
		return families[i].metricName() < families[j].metricName()
	})
	for _, f := range families {
		if err := f.writePrometheus(w); err != nil {
			return err
		}
	}
	return nil
}

// Handler serves GET /metrics on the registry. Other paths return 404 and
// methods other than GET/HEAD return 405.
func (r *Registry) Handler() http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		if req.URL.Path != "/metrics" {
			http.NotFound(w, req)
			return
		}
		if req.Method != http.MethodGet && req.Method != http.MethodHead {
			w.Header().Set("Allow", "GET, HEAD")
			w.WriteHeader(http.StatusMethodNotAllowed)
			return
		}
		var buf bytes.Buffer
		if err := r.WritePrometheus(&buf); err != nil {
			http.Error(w, "metrics encoding failed", http.StatusInternalServerError)
			return
		}
		w.Header().Set("Content-Type", contentType)
		w.WriteHeader(http.StatusOK)
		if req.Method == http.MethodGet {
			_, _ = w.Write(buf.Bytes())
		}
	})
}

// Counter is an unlabeled monotonic counter.
type Counter struct {
	vec *CounterVec
}

// Inc increments the counter by one.
func (c *Counter) Inc() {
	c.vec.Inc()
}

// Add increments the counter by value.
func (c *Counter) Add(value float64) {
	c.vec.Add(value)
}

// CounterVec is a counter partitioned by labels.
type CounterVec struct {
	name       string
	help       string
	labelNames []string
	mu         sync.RWMutex
	children   map[string]*counterChild
}

type counterChild struct {
	labels []string
	mu     sync.Mutex
	value  float64
}

// Inc increments the child counter for lvs by one.
func (v *CounterVec) Inc(lvs ...string) {
	v.Add(1, lvs...)
}

// Add increments the child counter for lvs by value.
func (v *CounterVec) Add(value float64, lvs ...string) {
	child := v.child(lvs)
	child.mu.Lock()
	child.value += value
	child.mu.Unlock()
}

func (v *CounterVec) child(lvs []string) *counterChild {
	checkLabelCount(v.name, v.labelNames, lvs)
	key := labelKey(lvs)
	v.mu.RLock()
	child := v.children[key]
	v.mu.RUnlock()
	if child != nil {
		return child
	}
	v.mu.Lock()
	defer v.mu.Unlock()
	if child = v.children[key]; child != nil {
		return child
	}
	child = &counterChild{labels: append([]string(nil), lvs...)}
	v.children[key] = child
	return child
}

func (v *CounterVec) metricName() string { return v.name }

func (v *CounterVec) writePrometheus(w io.Writer) error {
	var b strings.Builder
	appendHelpType(&b, v.name, v.help, "counter")
	samples := v.snapshot()
	sort.Slice(samples, func(i, j int) bool {
		return slices.Compare(samples[i].labels, samples[j].labels) < 0
	})
	for _, sample := range samples {
		fmt.Fprintf(&b, "%s%s %s\n", v.name, formatLabels(v.labelNames, sample.labels, "", ""), formatFloat(sample.value))
	}
	_, err := io.WriteString(w, b.String())
	return err
}

func (v *CounterVec) snapshot() []struct {
	labels []string
	value  float64
} {
	v.mu.RLock()
	defer v.mu.RUnlock()
	out := make([]struct {
		labels []string
		value  float64
	}, 0, len(v.children))
	for _, child := range v.children {
		child.mu.Lock()
		value := child.value
		child.mu.Unlock()
		out = append(out, struct {
			labels []string
			value  float64
		}{labels: append([]string(nil), child.labels...), value: value})
	}
	return out
}

// Gauge is an unlabeled value that can go up and down.
type Gauge struct {
	vec *GaugeVec
}

// Set replaces the gauge value.
func (g *Gauge) Set(value float64) {
	g.vec.Set(value)
}

// Add adds delta to the gauge value.
func (g *Gauge) Add(delta float64) {
	g.vec.Add(delta)
}

// GaugeVec is a gauge partitioned by labels.
type GaugeVec struct {
	name       string
	help       string
	labelNames []string
	mu         sync.RWMutex
	children   map[string]*gaugeChild
}

type gaugeChild struct {
	labels []string
	mu     sync.Mutex
	value  float64
}

// Set replaces the child gauge value for lvs.
func (v *GaugeVec) Set(value float64, lvs ...string) {
	child := v.child(lvs)
	child.mu.Lock()
	child.value = value
	child.mu.Unlock()
}

// Add adds delta to the child gauge value for lvs.
func (v *GaugeVec) Add(delta float64, lvs ...string) {
	child := v.child(lvs)
	child.mu.Lock()
	child.value += delta
	child.mu.Unlock()
}

func (v *GaugeVec) child(lvs []string) *gaugeChild {
	checkLabelCount(v.name, v.labelNames, lvs)
	key := labelKey(lvs)
	v.mu.RLock()
	child := v.children[key]
	v.mu.RUnlock()
	if child != nil {
		return child
	}
	v.mu.Lock()
	defer v.mu.Unlock()
	if child = v.children[key]; child != nil {
		return child
	}
	child = &gaugeChild{labels: append([]string(nil), lvs...)}
	v.children[key] = child
	return child
}

func (v *GaugeVec) metricName() string { return v.name }

func (v *GaugeVec) writePrometheus(w io.Writer) error {
	var b strings.Builder
	appendHelpType(&b, v.name, v.help, "gauge")
	type sample struct {
		labels []string
		value  float64
	}
	v.mu.RLock()
	samples := make([]sample, 0, len(v.children))
	for _, child := range v.children {
		child.mu.Lock()
		value := child.value
		child.mu.Unlock()
		samples = append(samples, sample{labels: append([]string(nil), child.labels...), value: value})
	}
	v.mu.RUnlock()
	sort.Slice(samples, func(i, j int) bool {
		return slices.Compare(samples[i].labels, samples[j].labels) < 0
	})
	for _, sample := range samples {
		fmt.Fprintf(&b, "%s%s %s\n", v.name, formatLabels(v.labelNames, sample.labels, "", ""), formatFloat(sample.value))
	}
	_, err := io.WriteString(w, b.String())
	return err
}

// Histogram is an unlabeled fixed-bucket histogram.
type Histogram struct {
	vec *HistogramVec
}

// Observe records one value in the histogram.
func (h *Histogram) Observe(value float64) {
	h.vec.Observe(value)
}

// HistogramVec is a fixed-bucket histogram partitioned by labels.
type HistogramVec struct {
	name       string
	help       string
	buckets    []float64
	labelNames []string
	mu         sync.RWMutex
	children   map[string]*histogramChild
}

type histogramChild struct {
	labels []string
	mu     sync.Mutex
	counts []uint64 // cumulative counts, finite buckets followed by +Inf
	sum    float64
	count  uint64
}

// Observe records one value for lvs.
func (v *HistogramVec) Observe(value float64, lvs ...string) {
	child := v.child(lvs)
	child.mu.Lock()
	for i, bound := range v.buckets {
		if value <= bound {
			child.counts[i]++
		}
	}
	child.counts[len(v.buckets)]++
	child.sum += value
	child.count++
	child.mu.Unlock()
}

func (v *HistogramVec) child(lvs []string) *histogramChild {
	checkLabelCount(v.name, v.labelNames, lvs)
	key := labelKey(lvs)
	v.mu.RLock()
	child := v.children[key]
	v.mu.RUnlock()
	if child != nil {
		return child
	}
	v.mu.Lock()
	defer v.mu.Unlock()
	if child = v.children[key]; child != nil {
		return child
	}
	child = &histogramChild{
		labels: append([]string(nil), lvs...),
		counts: make([]uint64, len(v.buckets)+1),
	}
	v.children[key] = child
	return child
}

func (v *HistogramVec) metricName() string { return v.name }

func (v *HistogramVec) writePrometheus(w io.Writer) error {
	var b strings.Builder
	appendHelpType(&b, v.name, v.help, "histogram")
	type sample struct {
		labels []string
		counts []uint64
		sum    float64
		count  uint64
	}
	v.mu.RLock()
	samples := make([]sample, 0, len(v.children))
	for _, child := range v.children {
		child.mu.Lock()
		samples = append(samples, sample{
			labels: append([]string(nil), child.labels...),
			counts: append([]uint64(nil), child.counts...),
			sum:    child.sum,
			count:  child.count,
		})
		child.mu.Unlock()
	}
	v.mu.RUnlock()
	sort.Slice(samples, func(i, j int) bool {
		return slices.Compare(samples[i].labels, samples[j].labels) < 0
	})
	for _, sample := range samples {
		for i, bound := range v.buckets {
			labels := formatLabels(v.labelNames, sample.labels, "le", formatFloat(bound))
			fmt.Fprintf(&b, "%s_bucket%s %d\n", v.name, labels, sample.counts[i])
		}
		infLabels := formatLabels(v.labelNames, sample.labels, "le", "+Inf")
		fmt.Fprintf(&b, "%s_bucket%s %d\n", v.name, infLabels, sample.counts[len(v.buckets)])
		baseLabels := formatLabels(v.labelNames, sample.labels, "", "")
		fmt.Fprintf(&b, "%s_sum%s %s\n", v.name, baseLabels, formatFloat(sample.sum))
		fmt.Fprintf(&b, "%s_count%s %d\n", v.name, baseLabels, sample.count)
	}
	_, err := io.WriteString(w, b.String())
	return err
}

// NewCounter registers an unlabeled counter.
func (r *Registry) NewCounter(name, help string) *Counter {
	vec := r.NewCounterVec(name, help)
	vec.child(nil)
	return &Counter{vec: vec}
}

// NewCounterVec registers a labeled counter family.
func (r *Registry) NewCounterVec(name, help string, labelNames ...string) *CounterVec {
	vec := &CounterVec{name: name, help: help, labelNames: append([]string(nil), labelNames...), children: map[string]*counterChild{}}
	r.add(vec)
	return vec
}

// NewGauge registers an unlabeled gauge.
func (r *Registry) NewGauge(name, help string) *Gauge {
	vec := r.NewGaugeVec(name, help)
	vec.child(nil)
	return &Gauge{vec: vec}
}

// NewGaugeVec registers a labeled gauge family.
func (r *Registry) NewGaugeVec(name, help string, labelNames ...string) *GaugeVec {
	vec := &GaugeVec{name: name, help: help, labelNames: append([]string(nil), labelNames...), children: map[string]*gaugeChild{}}
	r.add(vec)
	return vec
}

// NewHistogram registers an unlabeled fixed-bucket histogram.
func (r *Registry) NewHistogram(name, help string, buckets []float64) *Histogram {
	vec := r.NewHistogramVec(name, help, buckets)
	vec.child(nil)
	return &Histogram{vec: vec}
}

// NewHistogramVec registers a labeled fixed-bucket histogram family.
func (r *Registry) NewHistogramVec(name, help string, buckets []float64, labelNames ...string) *HistogramVec {
	normalized := normalizeBuckets(buckets)
	vec := &HistogramVec{
		name:       name,
		help:       help,
		buckets:    normalized,
		labelNames: append([]string(nil), labelNames...),
		children:   map[string]*histogramChild{},
	}
	r.add(vec)
	return vec
}

func normalizeBuckets(buckets []float64) []float64 {
	if len(buckets) == 0 {
		panic("metrics: histogram requires at least one bucket")
	}
	out := append([]float64(nil), buckets...)
	sort.Float64s(out)
	dedup := out[:0]
	for _, bound := range out {
		if math.IsNaN(bound) || math.IsInf(bound, 0) {
			panic("metrics: histogram buckets must be finite")
		}
		if len(dedup) > 0 && dedup[len(dedup)-1] == bound {
			continue
		}
		dedup = append(dedup, bound)
	}
	return dedup
}

func checkLabelCount(name string, labelNames, lvs []string) {
	if len(labelNames) != len(lvs) {
		panic(fmt.Sprintf("metrics: metric %q expects %d label values, got %d", name, len(labelNames), len(lvs)))
	}
}

func labelKey(lvs []string) string {
	var b strings.Builder
	for _, value := range lvs {
		b.WriteString(strconv.Itoa(len(value)))
		b.WriteByte(':')
		b.WriteString(value)
	}
	return b.String()
}

func appendHelpType(b *strings.Builder, name, help, metricType string) {
	fmt.Fprintf(b, "# HELP %s %s\n", name, escapeHelp(help))
	fmt.Fprintf(b, "# TYPE %s %s\n", name, metricType)
}

func formatLabels(names, values []string, extraName, extraValue string) string {
	if len(names) == 0 && extraName == "" {
		return ""
	}
	parts := make([]string, 0, len(names)+1)
	for i, name := range names {
		parts = append(parts, name+`="`+escapeLabelValue(values[i])+`"`)
	}
	if extraName != "" {
		parts = append(parts, extraName+`="`+escapeLabelValue(extraValue)+`"`)
	}
	return "{" + strings.Join(parts, ",") + "}"
}

var helpEscaper = strings.NewReplacer(`\`, `\\`, "\n", `\n`)
var labelEscaper = strings.NewReplacer(`\`, `\\`, `"`, `\"`, "\n", `\n`)

func escapeHelp(value string) string {
	return helpEscaper.Replace(value)
}

func escapeLabelValue(value string) string {
	return labelEscaper.Replace(value)
}

func formatFloat(value float64) string {
	switch {
	case math.IsNaN(value):
		return "NaN"
	case math.IsInf(value, 1):
		return "+Inf"
	case math.IsInf(value, -1):
		return "-Inf"
	default:
		return strconv.FormatFloat(value, 'g', -1, 64)
	}
}
