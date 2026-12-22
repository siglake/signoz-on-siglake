// Command loadgen makes telemetry shaped like that of a few dozen services on
// Kubernetes and sends it as OTLP over HTTP to one or more places. The same
// flags make the same records, whatever the number of workers and wherever
// they go, so that two stores can be given the same telemetry.
//
//	go run ./tests/siglake/loadgen -kind logs -rows 100000000 -start 2026-12-22T00:00:00Z -span 24h -to http://127.0.0.1:4318 -header siglake-workspace=big
package main

import (
	"bytes"
	"encoding/binary"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"log"
	"math"
	"math/rand/v2"
	"net/http"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/klauspost/compress/gzip"
	"go.opentelemetry.io/collector/pdata/pcommon"
	"go.opentelemetry.io/collector/pdata/plog"
	"go.opentelemetry.io/collector/pdata/plog/plogotlp"
	"go.opentelemetry.io/collector/pdata/pmetric"
	"go.opentelemetry.io/collector/pdata/pmetric/pmetricotlp"
	"go.opentelemetry.io/collector/pdata/ptrace"
	"go.opentelemetry.io/collector/pdata/ptrace/ptraceotlp"
)

var (
	kind     = flag.String("kind", "logs", "logs, traces or metrics")
	rows     = flag.Int64("rows", 1_000_000, "log records, or spans, to make; for metrics see -series")
	series   = flag.Int64("series", 100_000, "metrics: series, each with a point every -step for -span")
	step     = flag.Duration("step", time.Minute, "metrics: between two points of a series")
	start    = flag.String("start", "", "the first record's time (RFC 3339)")
	span     = flag.Duration("span", time.Hour, "the time the records are spread over")
	to       = flag.String("to", "http://127.0.0.1:4318", "where to send, separated by commas")
	header   = flag.String("header", "", "a header of every request, name=value")
	workers  = flag.Int("workers", 8, "requests made and sent at once")
	batch    = flag.Int("batch", 5000, "rows in a request")
	services = flag.Int("services", 60, "services")
	pods     = flag.Int("pods", 5, "pods of a service")
	seed     = flag.Uint64("seed", 1, "another seed makes other records")
	ids      = flag.Bool("ids", false, "logs: give each record the attribute siglake.id, twelve random hex digits, as the collector's transform does")
	packed   = flag.Bool("gzip", false, "send gzip")
)

var (
	routes   = []string{"/api/v1/items", "/api/v1/items/{id}", "/api/v1/cart", "/api/v1/checkout", "/api/v1/users/{id}", "/healthz", "/api/v2/search", "/api/v2/orders/{id}"}
	methods  = []string{"GET", "GET", "GET", "POST", "PUT", "DELETE"}
	codes    = []int64{200, 200, 200, 200, 200, 200, 201, 204, 301, 400, 401, 404, 404, 429, 500, 503}
	regions  = []string{"us-east-1", "us-west-2", "eu-west-1"}
	messages = []string{
		"request completed %s %s in %.2f ms for user %d",
		"cache lookup for key user:%[4]d took %.2[3]f ms on %[2]s",
		"failed to call upstream %[2]s: context deadline exceeded after %.2[3]f ms (user %[4]d)",
		"order placed by user %[4]d, total %.2[3]f",
		"retrying %[1]s %[2]s, attempt 2 of 5",
		"connection to database lost, reconnecting in %.0[3]f ms",
		"user %[4]d signed in from a new device",
		"slow query on %[2]s: %.2[3]f ms",
	}
	tables = []string{"items", "orders", "users", "carts", "payments"}
)

func fail(err error) {
	if err != nil {
		log.Fatal(err)
	}
}

func service(n int) string { return fmt.Sprintf("svc-%02d", n) }

func resource(to pcommon.Map, svc, pod int) {
	to.PutStr("service.name", service(svc))
	to.PutStr("service.version", fmt.Sprintf("1.%d.0", svc%7))
	to.PutStr("deployment.environment", []string{"production", "staging"}[svc%10/9])
	to.PutStr("host.name", fmt.Sprintf("ip-10-0-%d-%d", svc%16, pod))
	to.PutStr("cloud.region", regions[svc%len(regions)])
	to.PutStr("k8s.cluster.name", "main")
	to.PutStr("k8s.namespace.name", fmt.Sprintf("team-%d", svc%8))
	to.PutStr("k8s.deployment.name", service(svc))
	to.PutStr("k8s.pod.name", fmt.Sprintf("%s-7c9d8f-%04x", service(svc), pod*4096+svc))
	to.PutStr("k8s.node.name", fmt.Sprintf("node-%d", (svc*7+pod)%40))
}

func traceID(n uint64) (id pcommon.TraceID) {
	binary.BigEndian.PutUint64(id[:8], n*0x9E3779B97F4A7C15^*seed)
	binary.BigEndian.PutUint64(id[8:], n+1)
	return
}

func spanID(n uint64) (id pcommon.SpanID) {
	binary.BigEndian.PutUint64(id[:], (n+1)*0xD6E8FEB86659FD93)
	return
}

// logs makes the records [first, first+n), evenly spaced.
func logs(r *rand.Rand, first, n int64, t0 time.Time) ([]byte, error) {
	ld := plog.NewLogs()
	by := map[int]plog.LogRecordSlice{}
	gap := int64(*span) / *rows
	for i := first; i < first+n; i++ {
		svc, pod := int(math.Pow(r.Float64(), 2)*float64(*services)), r.IntN(*pods)
		held, ok := by[svc*1000+pod]
		if !ok {
			rl := ld.ResourceLogs().AppendEmpty()
			resource(rl.Resource().Attributes(), svc, pod)
			sl := rl.ScopeLogs().AppendEmpty()
			sl.Scope().SetName("io.app.logger")
			sl.Scope().SetVersion("2.1.0")
			held = sl.LogRecords()
			by[svc*1000+pod] = held
		}
		rec := held.AppendEmpty()
		at := pcommon.NewTimestampFromTime(t0.Add(time.Duration(i*gap + r.Int64N(gap))))
		rec.SetTimestamp(at)
		rec.SetObservedTimestamp(at)
		m, route, took, user := methods[r.IntN(len(methods))], routes[r.IntN(len(routes))], r.ExpFloat64()*40, r.IntN(100_000)
		code := codes[r.IntN(len(codes))]
		text, number := "INFO", plog.SeverityNumberInfo
		switch p := r.IntN(100); {
		case code >= 500 || p < 2:
			text, number = "ERROR", plog.SeverityNumberError
		case p < 8:
			text, number = "WARN", plog.SeverityNumberWarn
		case p < 25:
			text, number = "DEBUG", plog.SeverityNumberDebug
		}
		rec.SetSeverityText(text)
		rec.SetSeverityNumber(number)
		body := fmt.Sprintf(messages[r.IntN(len(messages))], m, route, took, user)
		if at := strings.Index(body, "%!(EXTRA"); at >= 0 {
			body = body[:at]
		}
		rec.Body().SetStr(body)
		a := rec.Attributes()
		a.PutStr("http.method", m)
		a.PutStr("http.route", route)
		a.PutInt("http.status_code", code)
		a.PutDouble("duration_ms", math.Round(took*100)/100)
		a.PutStr("user.id", fmt.Sprintf("u-%05d", user))
		a.PutStr("request.id", fmt.Sprintf("%016x", r.Uint64()))
		a.PutBool("cache.hit", r.IntN(3) > 0)
		a.PutStr("thread.name", fmt.Sprintf("worker-%d", r.IntN(32)))
		if *ids {
			a.PutStr("siglake.id", fmt.Sprintf("%012x", r.Uint64()>>16))
		}
		// Keys that only some services send, and a few that hardly anybody does.
		for k := range 3 {
			a.PutStr(fmt.Sprintf("app.%s.field%d", service(svc), (r.IntN(8)+k)%8), fmt.Sprintf("v%d", r.IntN(50)))
		}
		if r.IntN(100_000) == 0 {
			a.PutStr(fmt.Sprintf("rare.key%03d", r.IntN(200)), "yes")
		}
		if r.IntN(2) == 0 {
			rec.SetTraceID(traceID(uint64(i / 24)))
			rec.SetSpanID(spanID(uint64(i / 2)))
		}
	}
	return plogotlp.NewExportRequestFromLogs(ld).MarshalProto()
}

const spansOfTrace = 12

// traces makes whole traces of twelve spans: a request in at one service that calls two others and their database.
func traces(r *rand.Rand, first, n int64, t0 time.Time) ([]byte, error) {
	td := ptrace.NewTraces()
	by := map[int]ptrace.SpanSlice{}
	gap := int64(*span) / (*rows / spansOfTrace)
	add := func(svc int) ptrace.Span {
		pod := r.IntN(*pods)
		held, ok := by[svc*1000+pod]
		if !ok {
			rs := td.ResourceSpans().AppendEmpty()
			resource(rs.Resource().Attributes(), svc, pod)
			ss := rs.ScopeSpans().AppendEmpty()
			ss.Scope().SetName("io.app.tracer")
			held = ss.Spans()
			by[svc*1000+pod] = held
		}
		return held.AppendEmpty()
	}
	for t := first / spansOfTrace; t < (first+n)/spansOfTrace; t++ {
		at := t0.Add(time.Duration(t*gap + r.Int64N(gap)))
		next := uint64(t * spansOfTrace)
		id := traceID(uint64(t))
		put := func(svc int, name string, kind ptrace.SpanKind, parent uint64, root bool, from, took time.Duration, bad bool) uint64 {
			s := add(svc)
			own := next
			next++
			s.SetTraceID(id)
			s.SetSpanID(spanID(own))
			if !root {
				s.SetParentSpanID(spanID(parent))
			}
			s.SetName(name)
			s.SetKind(kind)
			s.SetStartTimestamp(pcommon.NewTimestampFromTime(at.Add(from)))
			s.SetEndTimestamp(pcommon.NewTimestampFromTime(at.Add(from + took)))
			if bad {
				s.Status().SetCode(ptrace.StatusCodeError)
				s.Status().SetMessage("upstream failed")
				e := s.Events().AppendEmpty()
				e.SetName("exception")
				e.SetTimestamp(s.EndTimestamp())
				e.Attributes().PutStr("exception.type", []string{"TimeoutError", "ValueError", "ConnectionError"}[r.IntN(3)])
				e.Attributes().PutStr("exception.message", fmt.Sprintf("call %d failed", r.IntN(20)))
				e.Attributes().PutStr("exception.stacktrace", "at handler (app.go:120)\n at serve (server.go:88)")
			}
			a := s.Attributes()
			a.PutStr("user.id", fmt.Sprintf("u-%05d", r.IntN(100_000)))
			switch kind {
			case ptrace.SpanKindServer:
				a.PutStr("http.request.method", "GET")
				a.PutStr("http.route", name)
				a.PutInt("http.response.status_code", map[bool]int64{true: 500, false: 200}[bad])
			case ptrace.SpanKindClient:
				if strings.HasPrefix(name, "SELECT") {
					a.PutStr("db.system", "postgresql")
					a.PutStr("db.name", "shop")
					a.PutStr("db.operation", "SELECT")
					a.PutStr("db.statement", name+" WHERE id = $1")
				} else {
					a.PutStr("http.request.method", "GET")
					a.PutStr("url.full", "http://"+name+"/api")
					a.PutStr("server.address", name)
				}
			}
			return own
		}
		ms := func(x float64) time.Duration { return time.Duration(x * float64(time.Millisecond)) }
		svc := int(math.Pow(r.Float64(), 2) * float64(*services))
		whole := 20 + r.ExpFloat64()*80
		bad := r.IntN(50) == 0
		root := put(svc, routes[r.IntN(len(routes))], ptrace.SpanKindServer, 0, true, 0, ms(whole), bad)
		put(svc, "authorize", ptrace.SpanKindInternal, root, false, ms(whole*.02), ms(whole*.05), false)
		for k := range 2 {
			callee := (svc*3 + k + 1) % *services
			from := .1 + .4*float64(k)
			out := put(svc, service(callee), ptrace.SpanKindClient, root, false, ms(whole*from), ms(whole*.35), bad && k == 1)
			in := put(callee, routes[(svc+k)%len(routes)], ptrace.SpanKindServer, out, false, ms(whole*(from+.02)), ms(whole*.3), bad && k == 1)
			for q := range 3 {
				put(callee, "SELECT "+tables[(callee+q)%len(tables)], ptrace.SpanKindClient, in, false, ms(whole*(from+.03+.08*float64(q))), ms(whole*.07), false)
			}
		}
	}
	return ptraceotlp.NewExportRequestFromTraces(td).MarshalProto()
}

const metricNames = 200

// metrics makes one point of each of the series [first, first+n) at the time t. A fifth of the names are histograms,
// two fifths counters that only grow, the rest gauges.
func metrics(first, n int64, tick int64, t time.Time) ([]byte, error) {
	md := pmetric.NewMetrics()
	type key struct{ place, name int64 }
	scopes := map[int64]pmetric.MetricSlice{}
	held := map[key]pmetric.Metric{}
	stamp, began := pcommon.NewTimestampFromTime(t), pcommon.NewTimestampFromTime(t.Add(-time.Duration(tick+1)**step))
	places := int64(*services * *pods)
	for i := first; i < first+n; i++ {
		name, place, own := i%metricNames, (i/metricNames)%places, i/metricNames/places
		ms, ok := scopes[place]
		if !ok {
			rm := md.ResourceMetrics().AppendEmpty()
			resource(rm.Resource().Attributes(), int(place)%*services, int(place) / *services)
			sm := rm.ScopeMetrics().AppendEmpty()
			sm.Scope().SetName("io.app.meter")
			ms = sm.Metrics()
			scopes[place] = ms
		}
		m, ok := held[key{place, name}]
		if !ok {
			m = ms.AppendEmpty()
			held[key{place, name}] = m
			switch name % 5 {
			case 0:
				m.SetName(fmt.Sprintf("app.latency%03d", name))
				m.SetUnit("ms")
				m.SetEmptyHistogram().SetAggregationTemporality(pmetric.AggregationTemporalityCumulative)
			case 1, 2:
				m.SetName(fmt.Sprintf("app.requests%03d", name))
				s := m.SetEmptySum()
				s.SetAggregationTemporality(pmetric.AggregationTemporalityCumulative)
				s.SetIsMonotonic(true)
			default:
				m.SetName(fmt.Sprintf("app.gauge%03d", name))
				m.SetEmptyGauge()
			}
		}
		labels := func(a pcommon.Map) {
			a.PutStr("route", routes[own%int64(len(routes))])
			a.PutStr("shard", fmt.Sprintf("shard-%d", own))
		}
		grown := float64(tick+1) * float64(1+i%17)
		switch m.Type() {
		case pmetric.MetricTypeHistogram:
			p := m.Histogram().DataPoints().AppendEmpty()
			p.SetTimestamp(stamp)
			p.SetStartTimestamp(began)
			p.ExplicitBounds().FromRaw([]float64{5, 10, 25, 50, 100, 250, 500, 1000})
			u := uint64(tick + 1)
			counts := []uint64{u * 5, u * 9, u * 14, u * 20, u * uint64(10+i%5), u * 6, u * 3, u, u / 7}
			var all uint64
			for _, c := range counts {
				all += c
			}
			p.BucketCounts().FromRaw(counts)
			p.SetCount(all)
			p.SetSum(float64(all) * 61)
			labels(p.Attributes())
		case pmetric.MetricTypeSum:
			p := m.Sum().DataPoints().AppendEmpty()
			p.SetTimestamp(stamp)
			p.SetStartTimestamp(began)
			p.SetDoubleValue(grown)
			labels(p.Attributes())
		default:
			p := m.Gauge().DataPoints().AppendEmpty()
			p.SetTimestamp(stamp)
			p.SetDoubleValue(50 + 40*math.Sin(float64(tick)/20+float64(i%97)))
			labels(p.Attributes())
		}
	}
	return pmetricotlp.NewExportRequestFromMetrics(md).MarshalProto()
}

func send(client *http.Client, url string, body []byte) {
	encoding := ""
	if *packed {
		var b bytes.Buffer
		w, _ := gzip.NewWriterLevel(&b, gzip.BestSpeed)
		_, _ = w.Write(body)
		_ = w.Close()
		body, encoding = b.Bytes(), "gzip"
	}
	for try := range 60 {
		req, err := http.NewRequest(http.MethodPost, url, bytes.NewReader(body))
		fail(err)
		req.Header.Set("Content-Type", "application/x-protobuf")
		if encoding != "" {
			req.Header.Set("Content-Encoding", encoding)
		}
		if name, value, ok := strings.Cut(*header, "="); ok {
			req.Header.Set(name, value)
		}
		resp, err := client.Do(req)
		if err == nil {
			said, _ := io.ReadAll(resp.Body)
			_ = resp.Body.Close()
			if resp.StatusCode == http.StatusOK {
				return
			}
			if resp.StatusCode != http.StatusTooManyRequests && resp.StatusCode < 500 {
				log.Fatalf("%s: %s: %s", url, resp.Status, said)
			}
			err = fmt.Errorf("%s: %s", resp.Status, said)
		}
		if try > 2 {
			log.Printf("again (%d): %v", try, err)
		}
		time.Sleep(time.Duration(try+1) * 200 * time.Millisecond)
	}
	log.Fatalf("%s: given up", url)
}

func main() {
	flag.Parse()
	t0, err := time.Parse(time.RFC3339, *start)
	fail(err)
	type job struct{ first, n, tick int64 }
	jobs := make(chan job, *workers)
	var total int64
	go func() {
		defer close(jobs)
		if *kind == "metrics" {
			for tick := range int64(*span / *step) {
				for at := int64(0); at < *series; at += int64(*batch) {
					jobs <- job{at, min(int64(*batch), *series-at), tick}
				}
			}
			return
		}
		each := int64(*batch)
		if *kind == "traces" {
			each = each / spansOfTrace * spansOfTrace
		}
		for at := int64(0); at < *rows; at += each {
			jobs <- job{at, min(each, *rows-at), 0}
		}
	}()
	urls := strings.Split(*to, ",")
	var sent, wire atomic.Int64
	client := &http.Client{Timeout: 5 * time.Minute, Transport: &http.Transport{MaxIdleConnsPerHost: *workers, MaxConnsPerHost: *workers}}
	began := time.Now()
	var wg sync.WaitGroup
	for range *workers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := range jobs {
				r := rand.New(rand.NewPCG(*seed, uint64(j.first)))
				var body []byte
				var err error
				switch *kind {
				case "logs":
					body, err = logs(r, j.first, j.n, t0)
				case "traces":
					body, err = traces(r, j.first, j.n, t0)
				case "metrics":
					body, err = metrics(j.first, j.n, j.tick, t0.Add(time.Duration(j.tick)**step))
				default:
					log.Fatalf("no kind %q", *kind)
				}
				fail(err)
				for _, u := range urls {
					send(client, u+"/v1/"+*kind, body)
				}
				sent.Add(j.n)
				wire.Add(int64(len(body)))
			}
		}()
	}
	done := make(chan struct{})
	go func() {
		for {
			select {
			case <-done:
				return
			case <-time.After(20 * time.Second):
				log.Printf("%d rows, %.0f a second", sent.Load(), float64(sent.Load())/time.Since(began).Seconds())
			}
		}
	}()
	wg.Wait()
	close(done)
	total = sent.Load()
	took := time.Since(began).Seconds()
	fail(json.NewEncoder(os.Stdout).Encode(map[string]any{"kind": *kind, "rows": total, "seconds": took, "rows_per_second": float64(total) / took, "otlp_bytes": wire.Load(), "mib_per_second": float64(wire.Load()) / took / (1 << 20)}))
}
