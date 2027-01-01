//go:build integration

package integration

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"math"
	"net"
	"net/http"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"sort"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/golang/snappy"
	"github.com/prometheus/prometheus/model/value"
	"github.com/prometheus/prometheus/prompb"
)

type server struct {
	*exec.Cmd
	done chan error
}

func (srv *server) stop(t *testing.T) {
	if srv.done != nil {
		_ = srv.Process.Signal(os.Interrupt)
		var err error
		select {
		case err = <-srv.done:
		case <-time.After(8 * time.Second):
			_ = srv.Process.Kill()
			err = <-srv.done
		}
		if err != nil {
			t.Logf("%s exited during shutdown: %v", srv.Path, err)
		}
		srv.done = nil
	}
}

func start(t *testing.T, bin, logPath, addr string, args ...string) *server {
	t.Helper()
	log, err := os.Create(logPath)
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := log.Close(); err != nil {
			t.Error(err)
		}
	}()
	cmd := exec.Command(bin, args...)
	cmd.Stdout, cmd.Stderr = log, log
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	srv := &server{Cmd: cmd, done: make(chan error, 1)}
	go func() { srv.done <- cmd.Wait() }()
	t.Cleanup(func() { srv.stop(t) })
	for deadline := time.Now().Add(15 * time.Second); time.Now().Before(deadline); {
		conn, err := net.DialTimeout("tcp", addr, 100*time.Millisecond)
		if err == nil {
			if err := conn.Close(); err != nil {
				t.Fatal(err)
			}
			return srv
		}
		select {
		case err := <-srv.done:
			srv.done = nil
			t.Fatalf("%s exited: %v. See %s", bin, err, logPath)
		case <-time.After(100 * time.Millisecond):
		}
	}
	t.Fatalf("timeout starting %s, see %s", bin, logPath)
	return nil
}

var client = &http.Client{Timeout: 4 * time.Second}

func get(t *testing.T, endpoint string) []byte {
	t.Helper()
	res, err := client.Get(endpoint)
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := res.Body.Close(); err != nil {
			t.Error(err)
		}
	}()
	body, err := io.ReadAll(res.Body)
	if err != nil || res.StatusCode != 200 {
		t.Fatalf("%s: %v %d %s", endpoint, err, res.StatusCode, body)
	}
	return body
}

func flush(t *testing.T, store string) {
	res, err := client.Post(store+"/internal/force_flush", "", nil)
	if err != nil {
		t.Fatal(err)
	}
	if err := res.Body.Close(); err != nil {
		t.Fatal(err)
	}
	if res.StatusCode/100 != 2 {
		t.Fatal(res.Status)
	}
}

func query(t *testing.T, base, expr string, at int64) map[string]string {
	t.Helper()
	params := url.Values{"query": {expr}, "time": {strconv.FormatInt(at, 10)}, "step": {"60s"}, "nocache": {"1"}}
	var response struct {
		Data struct {
			Result []struct {
				Metric map[string]string
				Value  []any
			}
		}
	}
	body := get(t, base+"/api/v1/query?"+params.Encode())
	if err := json.Unmarshal(body, &response); err != nil {
		t.Fatal(err)
	}
	got := map[string]string{}
	for _, result := range response.Data.Result {
		instance := result.Metric["instance"]
		if _, ok := got[instance]; ok {
			t.Fatalf("duplicate instance in %s: %s", expr, body)
		}
		got[instance] = result.Value[1].(string)
	}
	return got
}

func checkQuery(t *testing.T, base, expr string, at int64, want map[string]string) {
	t.Helper()
	if got := query(t, base, expr, at); !reflect.DeepEqual(got, want) {
		t.Fatalf("%s %s at %d got %v want %v", base, expr, at, got, want)
	}
}

type sample struct {
	Labels    string
	Timestamp int64
	Value     string
}

func export(t *testing.T, base string) []sample {
	params := url.Values{"match[]": {`{__name__=~"ALERTS|ALERTS_FOR_STATE|live:probe|nan_probe"}`}}
	decoder := json.NewDecoder(bytes.NewReader(get(t, base+"/api/v1/export?"+params.Encode())))
	var rows []sample
	for decoder.More() {
		var result struct {
			Metric     map[string]string
			Timestamps []int64
			Values     []json.RawMessage
		}
		if err := decoder.Decode(&result); err != nil {
			t.Fatal(err)
		}
		labels, _ := json.Marshal(result.Metric)
		for i, timestamp := range result.Timestamps {
			rows = append(rows, sample{string(labels), timestamp, string(result.Values[i])})
		}
	}
	sort.Slice(rows, func(i, j int) bool {
		if rows[i].Labels == rows[j].Labels {
			return rows[i].Timestamp < rows[j].Timestamp
		}
		return rows[i].Labels < rows[j].Labels
	})
	return rows
}

// Ordinary NaNs disappear from PromQL expression results. Send the two IEEE
// payloads explicitly through both remote write paths to test their distinction.
func writeNaNs(t *testing.T, base string, at int64) {
	var writeReq prompb.WriteRequest
	for _, kind := range []string{"ordinary", "stale"} {
		sampleValue := math.NaN()
		if kind == "stale" {
			sampleValue = math.Float64frombits(value.StaleNaN)
		}
		writeReq.Timeseries = append(writeReq.Timeseries, prompb.TimeSeries{
			Labels:  []prompb.Label{{Name: "__name__", Value: "nan_probe"}, {Name: "instance", Value: kind}},
			Samples: []prompb.Sample{{Timestamp: (at - 2) * 1000, Value: 9}, {Timestamp: at * 1000, Value: sampleValue}},
		})
	}
	raw, err := writeReq.Marshal()
	if err != nil {
		t.Fatal(err)
	}
	req, err := http.NewRequest("POST", base+"/api/v1/write", bytes.NewReader(snappy.Encode(nil, raw)))
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Content-Type", "application/x-protobuf")
	req.Header.Set("Content-Encoding", "snappy")
	resp, err := client.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := resp.Body.Close(); err != nil {
			t.Error(err)
		}
	}()
	if resp.StatusCode != 204 {
		t.Fatalf("NaN write returned %s", resp.Status)
	}
}

func eventually(t *testing.T, until int64, desc string, check func() bool) {
	t.Helper()
	for time.Now().Unix() < until {
		if check() {
			return
		}
		time.Sleep(200 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for %s", desc)
}

func TestAlertRoundTrip(t *testing.T) {
	t.Run("normal", func(t *testing.T) { runLifecycle(t, 0) })
	t.Run("staggered", func(t *testing.T) { runLifecycle(t, 2200*time.Millisecond) })
}

func runLifecycle(t *testing.T, stagger time.Duration) {
	work, err := os.MkdirTemp("", "vmalert-alerts-")
	if err != nil {
		t.Fatal(err)
	}
	t.Log("logs:", work)
	t.Cleanup(func() {
		if !t.Failed() {
			if err := os.RemoveAll(work); err != nil {
				t.Error(err)
			}
		}
	})
	config, err := os.ReadFile("../examples/collector.yaml")
	if err != nil {
		t.Fatal(err)
	}
	// Reserve independent loopback addresses while preparing configuration.
	var sockets []net.Listener
	var addrs []string
	for range 5 {
		listener, err := net.Listen("tcp4", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		sockets = append(sockets, listener)
		addrs = append(addrs, listener.Addr().String())
	}
	for _, listener := range sockets {
		if err := listener.Close(); err != nil {
			t.Fatal(err)
		}
	}
	direct, via, collector := addrs[0], addrs[1], addrs[2]
	for j, addr := range addrs[:2] {
		args := []string{
			"-httpListenAddr=" + addr,
			"-storageDataPath=" + filepath.Join(work, fmt.Sprintf("db%d", j)),
			"-memory.allowedBytes=128MB",
			"-search.latencyOffset=0s",
			"-search.disableCache",
			"-inmemoryDataFlushInterval=1s",
		}
		if j == 1 {
			args = append(args, "-relabelConfig=../examples/relabel.yaml")
		}
		start(t, "victoria-metrics-prod", filepath.Join(work, fmt.Sprintf("vm%d.log", j)), addr, args...)
	}
	cfg := strings.NewReplacer("127.0.0.1:18428", collector, "127.0.0.1:8428", via).Replace(string(config))
	path := filepath.Join(work, "collector.yaml")
	if err := os.WriteFile(path, []byte(cfg), 0600); err != nil {
		t.Fatal(err)
	}
	bin := os.Getenv("COLLECTOR")
	if bin == "" {
		bin = "../_build/otelcol-vmalert"
	}
	start(t, bin, filepath.Join(work, "collector.log"), collector, "--config="+path)
	// Let vmalert align every evaluation to the interval. An explicit
	// eval_offset bypasses alignment after a wall-clock correction.
	// Leave time to flush, query both stores, then restart within the for period.
	begin := time.Now().Unix()/2*2 + 8
	fire, end := begin+16, begin+24
	rules := fmt.Sprintf(`groups:
- name: lifecycle
  interval: 2s
  eval_delay: 0s
  eval_alignment: true
  rules:
  - alert: ProbeDown
    for: 16s
    expr: &probe '(label_set(vector(1), "instance", "a") or label_set(vector(1), "instance", "b")) and on() ((vector(time()) >= %d) and (vector(time()) < %d))'
    labels:
      team: ops
  - record: live:probe
    expr: *probe
    labels:
      team: ops
`, begin, end)
	rulePath := filepath.Join(work, "rules.yaml")
	if err := os.WriteFile(rulePath, []byte(rules), 0600); err != nil {
		t.Fatal(err)
	}
	stores := []string{"http://" + direct, "http://" + via}
	writes := []string{stores[0], "http://" + collector}
	launch := func(j, iteration int) *server {
		return start(t, "vmalert-prod", filepath.Join(work, fmt.Sprintf("alert%d-%d.log", j, iteration)), addrs[3+j],
			"-httpListenAddr="+addrs[3+j],
			"-rule="+rulePath,
			"-datasource.url="+stores[j],
			"-remoteRead.url="+stores[j],
			"-remoteWrite.url="+writes[j],
			"-notifier.blackhole",
			"-remoteWrite.concurrency=1",
			"-remoteWrite.flushInterval=100ms",
			"-group.maxStartDelay=10ms")
	}
	// Start both evaluators early enough in a tick to complete their first
	// flush before the shutdown barrier, away from the clock boundary.
	time.Sleep(time.Until(time.Unix(begin-4, 0).Add(500 * time.Millisecond)))
	alerts := []*server{launch(0, 0), launch(1, 0)}
	both := map[string]string{"a": "1", "b": "1"}
	active := strconv.FormatInt(begin, 10)
	states := map[string]string{"a": active, "b": active}
	for j, store := range stores {
		writeNaNs(t, writes[j], begin-60)
		eventually(t, begin+10, "persisted pending state on "+store, func() bool {
			flush(t, store)
			return reflect.DeepEqual(query(t, store, "ALERTS_FOR_STATE", begin), states) &&
				reflect.DeepEqual(query(t, store, `ALERTS{alertstate="pending"}`, begin), both)
		})
	}
	// Use the producers' evaluation history, independent of either write path.
	var gaps [2]map[string]restartGap
	eventually(t, begin+10, "both evaluators to finish the same pending tick", func() bool {
		tick := time.Now().Truncate(2 * time.Second)
		for j, addr := range addrs[3:] {
			gaps[j] = ruleHistory(t, addr, begin, fire, end)
			rows := 0
			for rule, bounds := range gaps[j] {
				if bounds.lastBefore != tick.Unix() {
					return false
				}
				// Two instances, each with one recording or two alert series.
				for _, count := range bounds.evaluations {
					rows += 2 * count
					if rule == "ProbeDown" {
						rows += 2 * count
					}
				}
			}
			want := fmt.Sprintf("vmalert_remotewrite_sent_rows_total %d", rows)
			if !strings.Contains(string(get(t, "http://"+addr+"/metrics")), "\n"+want+"\n") {
				return false
			}
		}
		return time.Since(tick) < 1500*time.Millisecond
	})
	var stopped sync.WaitGroup
	for _, evaluator := range alerts {
		stopped.Go(func() { evaluator.stop(t) })
	}
	stopped.Wait()
	// Startup evaluates the current tick. Wait for the next one
	// so a restarted evaluator cannot repeat the last persisted evaluation.
	nextTick := time.Unix(gaps[0]["ProbeDown"].lastBefore+2, 0)
	time.Sleep(time.Until(nextTick.Add(time.Second)))
	for j := range stores {
		if j == 1 && stagger > 0 {
			time.Sleep(stagger)
		}
		alerts[j] = launch(j, 1)
	}
	for j, addr := range addrs[3:] {
		eventually(t, fire+1, "restored pending alerts on "+addr, func() bool {
			var response struct {
				Data struct {
					Alerts []struct {
						Labels   map[string]string
						ActiveAt time.Time
						Restored bool
						State    string
					}
				}
			}
			if err := json.Unmarshal(get(t, "http://"+addr+"/api/v1/alerts"), &response); err != nil {
				t.Fatal(err)
			}
			instances := map[string]bool{}
			for _, alert := range response.Data.Alerts {
				if !alert.Restored || alert.ActiveAt.Unix() != begin || alert.State != "pending" {
					return false
				}
				instances[alert.Labels["instance"]] = true
			}
			return instances["a"] && instances["b"]
		})
		t.Log("restored both pending alerts", stores[j])
	}
	for _, store := range stores {
		eventually(t, end+12, "recording and alert stale markers on "+store, func() bool {
			flush(t, store)
			return reflect.DeepEqual(query(t, store, "stale_samples_over_time(live:probe[2s])", end), both) &&
				reflect.DeepEqual(query(t, store, "stale_samples_over_time(ALERTS_FOR_STATE[2s])", end), both)
		})
	}
	staggerObserved := false
	for j, addr := range addrs[3:] {
		after := ruleHistory(t, addr, begin, fire, end)
		for rule, gap := range gaps[j] {
			gap.firstAfter = after[rule].firstAfter
			for at, count := range after[rule].evaluations {
				gap.evaluations[at] = count
			}
			if j == 1 && gap.firstAfter > gaps[0][rule].firstAfter {
				staggerObserved = true
			}
			if gap.lastBefore < begin || gap.firstAfter <= gap.lastBefore || gap.firstAfter >= fire {
				t.Fatalf("invalid restart bounds for %s on %s: %+v", rule, addr, gap)
			}
			gaps[j][rule] = gap
		}
		t.Logf("%s evaluation bounds: %v", stores[j], gaps[j])
	}
	for _, evaluator := range alerts {
		evaluator.stop(t)
	}
	for _, store := range stores {
		empty := map[string]string{}
		for _, at := range []int64{begin, fire - 2, fire, end - 2, end} {
			pending, firing, state, record := empty, empty, empty, empty
			if at < end {
				state, record = states, both
				if at < fire {
					pending = both
				} else {
					firing = both
				}
			}
			checkQuery(t, store, `ALERTS{alertstate="pending"}`, at, pending)
			checkQuery(t, store, `ALERTS{alertstate="firing"}`, at, firing)
			checkQuery(t, store, "ALERTS_FOR_STATE", at, state)
			checkQuery(t, store, "live:probe", at, record)
		}
		checkQuery(t, store, `stale_samples_over_time(ALERTS{alertstate="pending"}[2s])`, fire, both)
		checkQuery(t, store, `stale_samples_over_time(ALERTS{alertstate="firing"}[2s])`, end, both)
		checkQuery(t, store, "nan_probe", begin-62, map[string]string{"ordinary": "9", "stale": "9"})
		checkQuery(t, store, "nan_probe", begin-60, map[string]string{"ordinary": "9"})
		checkQuery(t, store, "stale_samples_over_time(nan_probe[5s])", begin-60, map[string]string{"ordinary": "0", "stale": "1"})
	}
	baseline, actual := export(t, stores[0]), export(t, stores[1])
	if stagger > 0 && !staggerObserved {
		t.Fatal("stagger did not cross an evaluation boundary")
	}
	if err := compareSamples(baseline, actual, gaps, begin, fire); err != nil {
		t.Fatal(err)
	}
	t.Logf("verified %d direct and %d Collector samples", len(baseline), len(actual))
}
