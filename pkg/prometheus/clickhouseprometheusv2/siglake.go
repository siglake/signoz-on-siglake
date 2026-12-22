package clickhouseprometheusv2

import (
	"github.com/prometheus/prometheus/model/labels"
	"github.com/prometheus/prometheus/storage"
)

// Points are one series with its samples in the order of their times, for pkg/siglake, which finds them elsewhere and
// gives them to the engine in the form that this package does.
type Points struct {
	Labels labels.Labels
	Times  []int64
	Values []float64
}

// SeriesSetOf gives the engine series, those of the same labels made one.
func SeriesSetOf(each []Points) storage.SeriesSet {
	list := make([]*series, len(each))
	for i, one := range each {
		list[i] = &series{lset: one.Labels, ts: one.Times, vs: one.Values}
	}
	return newSeriesSet(sortAndMerge(list))
}
