package implinframonitoring

import (
	"context"
	"math"
	"slices"
	"strings"
	"time"

	"github.com/SigNoz/signoz/pkg/siglake/metrics"
	siglakestore "github.com/SigNoz/signoz/pkg/siglake/store"
	"github.com/SigNoz/signoz/pkg/types/inframonitoringtypes"
	qbtypes "github.com/SigNoz/signoz/pkg/types/querybuildertypes/querybuildertypesv5"
	"github.com/SigNoz/signoz/pkg/valuer"
	"golang.org/x/sync/errgroup"
)

// What these pages ask ClickHouse themselves, beside what they ask through the query builder, asked of Siglake where
// the telemetry is there. Every such question comes to the last points of a metric by some of its labels, of which
// there is one for each host, pod or container; what the ClickHouse questions then join and count is done here.

const milli = uint64(1_000_000)

// asking gives the last points in a window of these pages under the filter and that of the page's groups.
func (m *module) asking(ctx context.Context, orgID valuer.UUID, start, end int64, filter *qbtypes.Filter, pageGroups []map[string]string) (func(context.Context, metrics.Latest) ([]metrics.Last, error), error) {
	expression := ""
	if filter != nil {
		expression = filter.Expression
	}
	expression, options, err := metrics.FilterOf(ctx, orgID, m.telemetryMetadataStore, m.fl, m.logger, mergeFilterExpressions(expression, buildPageGroupsFilterExpr(pageGroups)), start, end)
	if err != nil {
		return nil, err
	}
	from, to, _, _, _, _, _ := alignedMetricWindow(start, end)
	return func(ctx context.Context, q metrics.Latest) ([]metrics.Last, error) {
		q.Start, q.End, q.Filter, q.Options = from*milli, to*milli, expression, options
		return q.Read(ctx, m.asks)
	}, nil
}

func namesOf(groupBy []qbtypes.GroupByKey) []string {
	names := make([]string, len(groupBy))
	for i := range groupBy {
		names[i] = groupBy[i].Name
	}
	return names
}

func eachNamed(known map[metrics.Stored]metrics.About, each func(metrics.Named)) {
	for stored, about := range known {
		for _, named := range stored.Names(about) {
			each(named)
		}
	}
}

func (m *module) statsInSiglake(ctx context.Context) (system, k8s bool, err error) {
	known, err := metrics.CatalogOf(m.asks).All(ctx, siglakestore.Lately)
	eachNamed(known, func(named metrics.Named) {
		system = system || strings.HasPrefix(named.Name, "system.")
		k8s = k8s || strings.HasPrefix(named.Name, "k8s.")
	})
	if err == nil && !system {
		system, err = metrics.Some(ctx, m.asks, "metric_name like 'system.%'")
	}
	if err == nil && !k8s {
		k8s, err = metrics.Some(ctx, m.asks, "metric_name like 'k8s.%'")
	}
	return system, k8s, err
}

func (m *module) earliestInSiglake(ctx context.Context, metricNames []string) (uint64, error) {
	first := int64(math.MaxInt64)
	known, err := metrics.Ever(ctx, m.asks, metricNames)
	eachNamed(known, func(named metrics.Named) {
		if named.First < first && slices.Contains(metricNames, named.Name) {
			first = named.First
		}
	})
	if err != nil || first == math.MaxInt64 {
		return 0, err
	}
	return uint64(first) / milli, nil
}

func (m *module) existenceInSiglake(ctx context.Context, metricNames []string, present map[string]bool) error {
	known, err := metrics.Ever(ctx, m.asks, metricNames)
	eachNamed(known, func(named metrics.Named) {
		if _, asked := present[named.Name]; asked {
			present[named.Name] = true
		}
	})
	return err
}

func (m *module) attributesInSiglake(ctx context.Context, metricNames []string, present map[string]bool) error {
	var asked []string
	for name := range present {
		asked = append(asked, name)
	}
	known, whole, err := metrics.Labels(ctx, m.asks, metrics.StoredNames(metricNames...), asked, time.Unix(0, 0))
	if err != nil {
		return err
	}
	for label := range known {
		if _, asked := present[label.Label]; !asked || present[label.Label] {
			continue
		}
		present[label.Label] = slices.ContainsFunc(metricNames, func(name string) bool {
			_, has := metrics.Has(name, label.Name, label.Kind)
			return has
		})
	}
	for _, there := range present {
		if !there && !whole {
			return siglakestore.StillReading()
		}
	}
	return nil
}

func (m *module) metadataInSiglake(ctx context.Context, orgID valuer.UUID, metricNames []string, groupBy []qbtypes.GroupByKey, additionalCols []string, filter *qbtypes.Filter, start, end int64) (map[string]map[string]string, error) {
	latest, err := m.asking(ctx, orgID, start, end, filter, nil)
	if err != nil {
		return nil, err
	}
	by := namesOf(groupBy)
	found, err := latest(ctx, metrics.Latest{Metrics: metricNames, By: by, With: additionalCols})
	if err != nil {
		return nil, err
	}
	result := make(map[string]map[string]string, len(found))
	for _, one := range found {
		about := make(map[string]string, len(by)+len(additionalCols))
		for i, name := range by {
			about[name] = one.By[i]
		}
		for i, name := range additionalCols {
			about[name] = one.With[i]
		}
		result[compositeKeyFromList(one.By)] = about
	}
	return result, nil
}

func (m *module) distinctCountsInSiglake(ctx context.Context, orgID valuer.UUID, start, end int64, filter *qbtypes.Filter, groupBy []qbtypes.GroupByKey, pageGroups []map[string]string, attrNames, metricNames []string) (map[string]map[string]int64, error) {
	latest, err := m.asking(ctx, orgID, start, end, filter, pageGroups)
	if err != nil {
		return nil, err
	}
	by := namesOf(groupBy)
	place := func(name string) int {
		if i := slices.Index(by[len(groupBy):], name); i >= 0 {
			return len(groupBy) + i
		}
		by = append(by, name)
		return len(by) - 1
	}
	attrs, identities := make([]int, len(attrNames)), make([][]int, len(attrNames))
	for i, attr := range attrNames {
		attrs[i] = place(attr)
		identity, ok := countAttrIdentityTuples[attr]
		if !ok {
			identity = []string{attr}
		}
		for _, name := range identity {
			identities[i] = append(identities[i], place(name))
		}
	}
	found, err := latest(ctx, metrics.Latest{Metrics: metricNames, By: by})
	if err != nil {
		return nil, err
	}
	result, seen := map[string]map[string]int64{}, map[string]bool{}
	for _, one := range found {
		group := compositeKeyFromList(one.By[:len(groupBy)])
		if result[group] == nil {
			result[group] = make(map[string]int64, len(attrNames))
			for _, attr := range attrNames {
				result[group][attr] = 0
			}
		}
		for i, attr := range attrNames {
			if one.By[attrs[i]] == "" {
				continue
			}
			entity := []string{attr, group}
			for _, at := range identities[i] {
				entity = append(entity, one.By[at])
			}
			if key := compositeKeyFromList(entity); !seen[key] {
				seen[key] = true
				result[group][attr]++
			}
		}
	}
	return result, nil
}

func (m *module) activeHostsInSiglake(ctx context.Context, metricNames []string, hostNameAttr string, sinceUnixMilli int64) (map[string]bool, error) {
	found, err := metrics.Latest{Metrics: metricNames, Start: uint64(max(sinceUnixMilli, 0)) * milli, End: math.MaxInt64, By: []string{hostNameAttr}, Held: 1}.Read(ctx, m.asks)
	active := make(map[string]bool, len(found))
	for _, one := range found {
		active[one.By[0]] = true
	}
	return active, err
}

func (m *module) hostCountsInSiglake(ctx context.Context, orgID valuer.UUID, req *inframonitoringtypes.PostableHosts, metricNames []string, pageGroups []map[string]string, sinceUnixMilli int64) (map[string]groupHostStatusCounts, error) {
	var filter *qbtypes.Filter
	if req.Filter != nil {
		filter = &req.Filter.Filter
	}
	latest, err := m.asking(ctx, orgID, req.Start, req.End, filter, pageGroups)
	if err != nil {
		return nil, err
	}
	active, err := m.activeHostsInSiglake(ctx, metricNames, inframonitoringtypes.HostNameAttrKey, sinceUnixMilli)
	if err != nil {
		return nil, err
	}
	found, err := latest(ctx, metrics.Latest{Metrics: metricNames, By: append(namesOf(req.GroupBy), inframonitoringtypes.HostNameAttrKey)})
	if err != nil {
		return nil, err
	}
	result := map[string]groupHostStatusCounts{}
	for _, one := range found {
		group, host := compositeKeyFromList(one.By[:len(req.GroupBy)]), one.By[len(req.GroupBy)]
		counts := result[group]
		if active[host] {
			counts.Active++
		} else if host != "" {
			counts.Inactive++
		}
		result[group] = counts
	}
	return result, nil
}

func (m *module) nodeConditionsInSiglake(ctx context.Context, orgID valuer.UUID, start, end int64, filter *qbtypes.Filter, groupBy []qbtypes.GroupByKey, pageGroups []map[string]string, wanted []inframonitoringtypes.NodeCondition) (map[string]nodeConditionCounts, error) {
	latest, err := m.asking(ctx, orgID, start, end, filter, pageGroups)
	if err != nil {
		return nil, err
	}
	found, err := latest(ctx, metrics.Latest{Metrics: []string{nodeConditionMetricName}, By: append([]string{inframonitoringtypes.NodeNameAttrKey}, namesOf(groupBy)...), Held: 1})
	if err != nil {
		return nil, err
	}
	result := map[string]nodeConditionCounts{}
	for _, one := range found {
		ready, not := one.Value == inframonitoringtypes.NodeConditionNumReady, one.Value == inframonitoringtypes.NodeConditionNumNotReady
		asked := len(wanted) == 0 || ready && slices.Contains(wanted, inframonitoringtypes.NodeConditionReady) ||
			not && slices.ContainsFunc(wanted, func(c inframonitoringtypes.NodeCondition) bool { return c != inframonitoringtypes.NodeConditionReady })
		if !asked {
			continue
		}
		group := compositeKeyFromList(one.By[1:])
		counts := result[group]
		if ready {
			counts.Ready++
		} else if not {
			counts.NotReady++
		}
		result[group] = counts
	}
	return result, nil
}

// container is what tells one from another: its pod and its name in it.
type container struct{ pod, name string }

var ofContainer = []string{podUIDAttrKey, containerNameAttrKey}

// reasonsWorst are the reasons of containers that say most of their pod, the last the most.
var reasonsWorst = []string{"ContainerCannotRun", "Error", "OOMKilled", "ContainerCreating", "CreateContainerConfigError", "ErrImagePull", "ImagePullBackOff", "CrashLoopBackOff"}

var podReasons = map[float64]string{1: "Evicted", 2: "NodeAffinity", 3: "NodeLost", 4: "Shutdown", 5: "UnexpectedAdmissionError"}

var podPhases = map[float64]string{1: "Pending", 2: "Running", 3: "Completed", 4: "Failed", 5: "Unknown"}

// shown reports whether a status is one of those wanted, all where none is named.
func shown[S interface{ StringValue() string }](status string, wanted []S) bool {
	return len(wanted) == 0 || slices.ContainsFunc(wanted, func(s S) bool { return s.StringValue() == strings.ToLower(status) })
}

func (m *module) podStatusesInSiglake(ctx context.Context, orgID valuer.UUID, start, end int64, filter *qbtypes.Filter, groupBy []qbtypes.GroupByKey, pageGroups []map[string]string, wanted []inframonitoringtypes.PodStatus) (map[string]podStatusCounts, error) {
	latest, err := m.asking(ctx, orgID, start, end, filter, pageGroups)
	if err != nil {
		return nil, err
	}
	var phases, ofPods, ofContainers []metrics.Last
	g, ctx := errgroup.WithContext(ctx)
	ask := func(into *[]metrics.Last, q metrics.Latest) {
		g.Go(func() (err error) {
			q.Held = 1
			*into, err = latest(ctx, q)
			return err
		})
	}
	ask(&phases, metrics.Latest{Metrics: []string{podPhaseMetricName}, By: []string{podUIDAttrKey}, With: namesOf(groupBy)})
	ask(&ofPods, metrics.Latest{Metrics: []string{podStatusReasonMetricName}, By: []string{podUIDAttrKey}})
	ask(&ofContainers, metrics.Latest{Metrics: []string{containerStatusReasonMetricName}, By: []string{podUIDAttrKey, containerNameAttrKey, containerStatusReasonAttrKey}})
	if err := g.Wait(); err != nil {
		return nil, err
	}
	reasons := map[string]string{}
	for _, one := range ofPods {
		reasons[one.By[0]] = podReasons[one.Value]
	}
	worst := map[string]string{}
	for _, one := range ofContainers {
		pod, reason := one.By[0], one.By[2]
		if was, ok := worst[pod]; one.Value == 1 && (!ok || slices.Index(reasonsWorst, reason) > slices.Index(reasonsWorst, was)) {
			worst[pod] = reason
		}
	}
	result := map[string]podStatusCounts{}
	for _, one := range phases {
		pod := one.By[0]
		status := firstOf(worst[pod], reasons[pod], podPhases[one.Value], "Unknown")
		if !shown(status, wanted) {
			continue
		}
		group := compositeKeyFromList(one.With)
		counts := result[group]
		if n := counts.of(status); n != nil {
			*n++
		}
		result[group] = counts
	}
	return result, nil
}

func firstOf(texts ...string) string {
	for _, text := range texts {
		if text != "" {
			return text
		}
	}
	return ""
}

func (c *podStatusCounts) of(status string) *int {
	return map[string]*int{
		"Pending": &c.Pending, "Running": &c.Running, "Failed": &c.Failed, "Unknown": &c.Unknown, "CrashLoopBackOff": &c.CrashLoopBackOff, "ImagePullBackOff": &c.ImagePullBackOff,
		"ErrImagePull": &c.ErrImagePull, "CreateContainerConfigError": &c.CreateContainerConfigError, "ContainerCreating": &c.ContainerCreating, "OOMKilled": &c.OOMKilled,
		"Completed": &c.Completed, "Error": &c.Error, "ContainerCannotRun": &c.ContainerCannotRun, "Evicted": &c.Evicted, "NodeAffinity": &c.NodeAffinity, "NodeLost": &c.NodeLost,
		"Shutdown": &c.Shutdown, "UnexpectedAdmissionError": &c.UnexpectedAdmissionError,
	}[status]
}

func (c *containerStatusCounts) of(status string) *int {
	return map[string]*int{
		"Running": &c.Running, "Waiting": &c.Waiting, "Terminated": &c.Terminated, "CrashLoopBackOff": &c.CrashLoopBackOff, "ImagePullBackOff": &c.ImagePullBackOff, "ErrImagePull": &c.ErrImagePull,
		"CreateContainerConfigError": &c.CreateContainerConfigError, "ContainerCreating": &c.ContainerCreating, "OOMKilled": &c.OOMKilled, "Completed": &c.Completed, "Error": &c.Error,
		"ContainerCannotRun": &c.ContainerCannotRun, "Unknown": &c.Unknown,
	}[status]
}

func (m *module) containerStatusesInSiglake(ctx context.Context, orgID valuer.UUID, start, end int64, filter *qbtypes.Filter, groupBy []qbtypes.GroupByKey, pageGroups []map[string]string, wanted []inframonitoringtypes.ContainerStatus) (map[string]containerStatusCounts, error) {
	latest, err := m.asking(ctx, orgID, start, end, filter, pageGroups)
	if err != nil {
		return nil, err
	}
	states, err := latest(ctx, metrics.Latest{Metrics: []string{containerStatusStateMetricName}, By: ofContainer, Held: 1, With: namesOf(groupBy), While: containerStatusStateAttrKey})
	if err != nil {
		return nil, err
	}
	reasons, err := latest(ctx, metrics.Latest{Metrics: []string{containerStatusReasonMetricName}, By: append(slices.Clone(ofContainer), containerStatusReasonAttrKey), Held: 1})
	if err != nil {
		return nil, err
	}
	now := map[container]metrics.Last{}
	for _, one := range reasons {
		of := container{one.By[0], one.By[1]}
		if was, ok := now[of]; one.Value == 1 && (!ok || one.At > was.At) {
			now[of] = one
		}
	}
	result := map[string]containerStatusCounts{}
	for _, one := range states {
		reason := ""
		if last, ok := now[container{one.By[0], one.By[1]}]; ok {
			reason = last.By[2]
		}
		status := firstOf(reason, map[string]string{"running": "Running", "terminated": "Terminated", "waiting": "Waiting"}[one.While], "Unknown")
		if !shown(status, wanted) {
			continue
		}
		group := compositeKeyFromList(one.With)
		counts := result[group]
		if n := counts.of(status); n != nil {
			*n++
		}
		result[group] = counts
	}
	return result, nil
}

// ofContainersInSiglake gives a metric's last value of each container, by the group it is in.
func (m *module) ofContainersInSiglake(ctx context.Context, orgID valuer.UUID, metric string, start, end int64, filter *qbtypes.Filter, groupBy []qbtypes.GroupByKey, pageGroups []map[string]string, each func(group string, value float64)) error {
	latest, err := m.asking(ctx, orgID, start, end, filter, pageGroups)
	if err != nil {
		return err
	}
	found, err := latest(ctx, metrics.Latest{Metrics: []string{metric}, By: ofContainer, Held: 1, With: namesOf(groupBy)})
	for _, one := range found {
		each(compositeKeyFromList(one.With), one.Value)
	}
	return err
}

func (m *module) restartsInSiglake(ctx context.Context, orgID valuer.UUID, start, end int64, filter *qbtypes.Filter, groupBy []qbtypes.GroupByKey, pageGroups []map[string]string) (map[string]int64, error) {
	sums := map[string]float64{}
	err := m.ofContainersInSiglake(ctx, orgID, containerRestartsMetricName, start, end, filter, groupBy, pageGroups, func(group string, value float64) { sums[group] += value })
	result := make(map[string]int64, len(sums))
	for group, n := range sums {
		result[group] = int64(n)
	}
	return result, err
}

func (m *module) readyInSiglake(ctx context.Context, orgID valuer.UUID, start, end int64, filter *qbtypes.Filter, groupBy []qbtypes.GroupByKey, pageGroups []map[string]string) (map[string]containerReadyCounts, error) {
	result := map[string]containerReadyCounts{}
	err := m.ofContainersInSiglake(ctx, orgID, containerReadyMetricName, start, end, filter, groupBy, pageGroups, func(group string, value float64) {
		counts := result[group]
		if value == 1 {
			counts.Ready++
		} else if value < 1 {
			counts.NotReady++
		}
		result[group] = counts
	})
	return result, err
}
