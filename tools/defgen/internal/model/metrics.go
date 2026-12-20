package model

import (
	"fmt"
	"io/fs"
	"regexp"
	"slices"
	"strconv"
	"strings"

	"google.golang.org/protobuf/reflect/protoregistry"
)

// MetricType is the Prometheus kind of a metric.
type MetricType int

const (
	// MetricGauge is a Prometheus gauge.
	MetricGauge MetricType = iota + 1
	// MetricCounter is a Prometheus counter.
	MetricCounter
	// MetricHistogram is a Prometheus histogram.
	MetricHistogram
)

// String returns the lowercase Prometheus metric type name.
func (t MetricType) String() string {
	switch t {
	case MetricGauge:
		return "gauge"
	case MetricCounter:
		return "counter"
	case MetricHistogram:
		return "histogram"
	}
	return ""
}

// Metric is one validated metric definition.
type Metric struct {
	name        string
	typ         MetricType
	labels      []string
	description string
	ident       string
	handleType  string
}

// Name returns the Prometheus metric name.
func (m Metric) Name() string { return m.name }

// Type returns the metric type.
func (m Metric) Type() MetricType { return m.typ }

// Labels returns a copy of the metric label names.
func (m Metric) Labels() []string { return slices.Clone(m.labels) }

// Description returns the HELP line description.
func (m Metric) Description() string { return m.description }

// Ident returns the generated Go identifier for the metric item.
func (m Metric) Ident() string { return m.ident }

// HandleType returns the generated Go handle type name.
func (m Metric) HandleType() string { return m.handleType }

// MetricList is the validated list of metrics.
type MetricList struct {
	path    string
	name    string
	metrics []Metric
}

// Path returns the slash-separated path of the .txtpb file.
func (l *MetricList) Path() string { return l.path }

// Name returns the base name of the list without ".txtpb".
func (l *MetricList) Name() string { return l.name }

// Metrics returns a copy of the metrics in list order.
func (l *MetricList) Metrics() []Metric {
	out := make([]Metric, len(l.metrics))
	for i, m := range l.metrics {
		m.labels = slices.Clone(m.labels)
		out[i] = m
	}
	return out
}

var (
	metricNameRE = regexp.MustCompile(`^osmia_[a-z0-9]+(_[a-z0-9]+)*$`)
	labelNameRE  = regexp.MustCompile(`^[a-z][a-z0-9]*(_[a-z0-9]+)*$`)

	processMetrics = map[string]MetricType{
		"process_start_time_seconds":    MetricGauge,
		"process_cpu_seconds_total":     MetricCounter,
		"process_resident_memory_bytes": MetricGauge,
		"process_open_fds":              MetricGauge,
		"process_max_fds":               MetricGauge,
	}
	baseUnits  = []string{"seconds", "bytes"}
	otherUnits = []string{
		"nanoseconds", "microseconds", "milliseconds", "ns", "us", "ms",
		"minutes", "hours", "days",
		"bits", "kilobytes", "megabytes", "gigabytes", "kibibytes", "mebibytes", "gibibytes",
		"kb", "mb", "gb", "kib", "mib", "gib",
	}
)

func parseMetricType(short string) (MetricType, bool) {
	switch short {
	case "gauge":
		return MetricGauge, true
	case "counter":
		return MetricCounter, true
	case "histogram":
		return MetricHistogram, true
	}
	return 0, false
}

func readMetrics(root fs.FS, p string, files *protoregistry.Files) (*MetricList, *GenericList, SourceDoc, error) {
	l, doc, err := readGenericList(root, p, files)
	if err != nil {
		return nil, nil, SourceDoc{}, err
	}
	ml := &MetricList{path: p, name: l.name}
	for _, item := range l.items {
		name := item[0].(StringValue).val
		typ, ok := parseMetricType(ShortName(l.Value(item, "type").(EnumValue).val))
		if !ok {
			return nil, nil, SourceDoc{}, fmt.Errorf("%s: metric %q has unknown type %q", p, name, ShortName(l.Value(item, "type").(EnumValue).val))
		}
		id := GoName(name)
		ml.metrics = append(ml.metrics, Metric{
			name:        name,
			typ:         typ,
			labels:      l.Value(item, "labels").(StringsValue).Vals(),
			description: l.Value(item, "description").(StringValue).val,
			ident:       id,
			handleType:  id + "Metric",
		})
	}
	if err := checkMetricIdents(l, ml.metrics); err != nil {
		return nil, nil, SourceDoc{}, err
	}
	return ml, l, doc, nil
}

func checkMetrics(l *GenericList) error {
	for i, item := range l.items {
		if err := checkMetric(l, item); err != nil {
			return fmt.Errorf("%s: item %d: the metric %q %w", l.path, i+1, item[0].(StringValue).val, err)
		}
	}
	return nil
}

func checkMetric(l *GenericList, item []FieldValue) error {
	name := item[0].(StringValue).val
	typName := ShortName(l.Value(item, "type").(EnumValue).val)
	labels := l.Value(item, "labels").(StringsValue).Vals()
	if want, ok := processMetrics[name]; ok {
		if typName != want.String() || len(labels) > 0 {
			return fmt.Errorf("is a standard metric of the process, so it must be a %s with no labels", want)
		}
	} else if !metricNameRE.MatchString(name) {
		return fmt.Errorf("must begin with \"osmia_\" and be lowercase letters and digits, with one \"_\" between the words, unless it is a standard metric of the process")
	}
	words := strings.Split(name, "_")
	total := words[len(words)-1] == "total"
	switch {
	case typName == MetricCounter.String() && !total:
		return fmt.Errorf("is a counter, so its name must end with \"_total\"")
	case typName != MetricCounter.String() && total:
		return fmt.Errorf("is a %s, so its name must not end with \"_total\"; only the name of a counter ends with it", typName)
	}
	last := len(words) - 1
	if total {
		last--
	}
	for i, w := range words {
		switch {
		case slices.Contains(otherUnits, w):
			return fmt.Errorf("has the unit %q in its name; use seconds or bytes", w)
		case slices.Contains(baseUnits, w) && i != last:
			return fmt.Errorf("has the unit %q in its name, but the unit must be the last word of the name, before \"_total\" in a counter", w)
		}
	}
	if err := checkMetricLabels(typName, labels); err != nil {
		return err
	}
	if l.Value(item, "description").(StringValue).val == "" {
		return fmt.Errorf("has no description; /metrics returns the description in the HELP line")
	}
	return nil
}

func checkMetricLabels(typ string, labels []string) error {
	seen := map[string]bool{}
	for _, label := range labels {
		switch {
		case !labelNameRE.MatchString(label):
			return fmt.Errorf("has the label %q, but a label must be lowercase letters and digits, with one \"_\" between the words", label)
		case seen[label]:
			return fmt.Errorf("has the label %q twice", label)
		case slices.Contains(strings.Split(label, "_"), "tenant"):
			return fmt.Errorf("has the label %q, but a label must not hold a tenant ID", label)
		case typ == MetricHistogram.String() && label == "le":
			return fmt.Errorf("is a histogram, so it must not have the label \"le\"; the buckets of a histogram use it")
		}
		seen[label] = true
	}
	return nil
}

func checkMetricIdents(l *GenericList, metrics []Metric) error {
	idents := map[string]string{
		"Item":        "the type Item",
		"Items":       "the function Items",
		"Registry":    "the type Registry",
		"NewRegistry": "the function NewRegistry",
	}
	for _, e := range l.Enums() {
		idents[EnumType(e)] = "the enum " + string(e.FullName())
		for _, ev := range EnumValues(e) {
			idents[EnumConst(ev)] = fmt.Sprintf("the value %s of the enum %s", ev.Name(), e.FullName())
		}
	}
	for _, mt := range metrics {
		idents[mt.ident] = strconv.Quote(mt.name)
	}
	for i, mt := range metrics {
		if other, ok := idents[mt.handleType]; ok {
			return fmt.Errorf("%s: item %d: the metric %q gives the Go type %s, which %s also gives", l.path, i+1, mt.name, mt.handleType, other)
		}
		idents[mt.handleType] = fmt.Sprintf("the handle of %q", mt.name)
	}
	return nil
}
