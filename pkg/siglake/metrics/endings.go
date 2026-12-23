package metrics

import (
	"fmt"

	"github.com/SigNoz/signoz/pkg/siglake/sqlgen"
)

// Ending is the points of all the metrics that are named as they are stored with an end to it: none, or what SigNoz's
// collector calls a part of a histogram or a summary.
type Ending struct {
	Part
	Suffix string
	// Made is the label that such a metric's series have by their place in the point, empty for none. It is not among the
	// labels that are read here.
	Made string
}

// Endings are all that there are. Together their points are the points of all of SigNoz's metrics, a stored one in each
// of the metrics that are made of it.
func Endings() []Ending {
	var endings []Ending
	add := func(p Part, suffix string) {
		e := Ending{Part: p, Suffix: suffix, Made: p.label}
		e.where = e.where[1:] // the first was the name
		e.name, e.label = "metric_name", ""
		if suffix != "" {
			e.name = fmt.Sprintf("(metric_name || %s)", sqlgen.Str(suffix))
		}
		endings = append(endings, e)
	}
	add(simple(""), "")
	add(sketchOf(""), "")
	for _, kind := range []string{histogram, exponential, summary} {
		for _, suffix := range suffixes {
			if p, ok := made("", suffix, kind, nil); ok {
				add(p, suffix)
			}
		}
	}
	return endings
}

// Conds are what a row must meet to be a point of such a metric.
func (e Ending) Conds() []string { return e.where }

// Label is a label of the series, false for the one that is not read here.
func (e Ending) Label(name string) (sqlgen.Column, bool) {
	return Source{Part: e.Part}.Label(name), e.Made == "" || name != e.Made
}

// Beside is one of the columns that SigNoz's tables of series have beside the labels.
func (e Ending) Beside(name string) (sqlgen.Column, bool) {
	return Source{Part: e.Part}.intrinsic(name)
}
