//go:build integration

package integration

import (
	"encoding/json"
	"fmt"
	"maps"
	"net/url"
	"testing"
	"time"
)

// Each rule can stop at a different evaluation within the group.
type restartGap struct {
	lastBefore int64
	firstAfter int64
}

// Read the query timestamps from vmalert itself. Inferring a gap from the
// stored samples would make a dropped write look like a missed evaluation.
func ruleHistory(t *testing.T, addr string, begin, fire int64) map[string]restartGap {
	t.Helper()
	var response struct {
		Data struct {
			Groups []struct {
				Rules []struct {
					Name    string
					ID      string
					GroupID string `json:"group_id"`
				}
			}
		}
	}
	base := "http://" + addr + "/api/v1/"
	if err := json.Unmarshal(get(t, base+"rules"), &response); err != nil {
		t.Fatal(err)
	}
	if len(response.Data.Groups) != 1 || len(response.Data.Groups[0].Rules) != 2 {
		t.Fatalf("expected two lifecycle rules on %s", addr)
	}
	history := map[string]restartGap{}
	for _, rule := range response.Data.Groups[0].Rules {
		params := url.Values{"group_id": {rule.GroupID}, "rule_id": {rule.ID}}
		var detail struct {
			Updates []struct {
				At    time.Time
				Error json.RawMessage
			}
		}
		if err := json.Unmarshal(get(t, base+"rule?"+params.Encode()), &detail); err != nil {
			t.Fatal(err)
		}
		var bounds restartGap
		for _, update := range detail.Updates {
			at := update.At.Unix()
			if at < begin || at >= fire {
				continue
			}
			if len(update.Error) > 0 && string(update.Error) != "null" {
				t.Fatalf("evaluation failed: %s", update.Error)
			}
			if bounds.firstAfter == 0 || at < bounds.firstAfter {
				bounds.firstAfter = at
			}
			bounds.lastBefore = max(bounds.lastBefore, at)
		}
		if bounds.firstAfter == 0 {
			t.Fatalf("no pending evaluations for %s: %+v", rule.Name, detail)
		}
		history[rule.Name] = bounds
	}
	return history
}

// Each pending evaluation repeats the activation timestamp, pending gauge and
// recording result from the first tick. Only those exact rows may be absent
// between the old process's last evaluation and the new process's first.
func compareSamples(direct, via []sample, gaps [2]map[string]restartGap, begin int64) error {
	var expected [2]map[sample]int
	for i, rows := range [][]sample{direct, via} {
		counts := map[sample]int{}
		for _, row := range rows {
			counts[row]++
		}
		series := map[string]int{}
		for _, row := range rows {
			if row.Timestamp != begin*1000 {
				continue
			}
			var labels map[string]string
			if err := json.Unmarshal([]byte(row.Labels), &labels); err != nil {
				return err
			}
			name := labels["__name__"]
			rule := "ProbeDown"
			switch name {
			case "live:probe":
				rule = name
			case "ALERTS_FOR_STATE", "ALERTS":
			default:
				return fmt.Errorf("unexpected initial metric %s", name)
			}
			series[name]++
			gap := gaps[i][rule]
			for at := gap.lastBefore + 2; at < gap.firstAfter; at += 2 {
				missing := sample{row.Labels, at * 1000, row.Value}
				if counts[missing] != 0 {
					return fmt.Errorf("unexpected write during %s restart: %v", rule, missing)
				}
				counts[missing] = 1
			}
		}
		if !maps.Equal(series, map[string]int{"ALERTS": 2, "ALERTS_FOR_STATE": 2, "live:probe": 2}) {
			return fmt.Errorf("unexpected initial series: %v", series)
		}
		expected[i] = counts
	}
	for i, counts := range expected {
		for row, n := range counts {
			if other := expected[1-i][row]; other != n {
				return fmt.Errorf("path %d has %d copies of %v, other path has %d", i, n, row, other)
			}
		}
	}
	return nil
}

func TestRestartComparison(t *testing.T) {
	const begin = 100
	var direct, via []sample
	for _, name := range []string{"ALERTS", "ALERTS_FOR_STATE", "live:probe"} {
		for _, instance := range []string{"a", "b"} {
			for _, at := range []int64{100, 102, 104, 106, 108} {
				row := sample{fmt.Sprintf(`{"__name__":"%s","instance":"%s"}`, name, instance), at * 1000, "1"}
				direct = append(direct, row)
				if at != 104 || name == "live:probe" {
					via = append(via, row)
				}
			}
		}
	}
	gaps := [2]map[string]restartGap{
		{"ProbeDown": {102, 104}, "live:probe": {102, 104}},
		{"ProbeDown": {102, 106}, "live:probe": {102, 104}},
	}
	if err := compareSamples(direct, via, gaps, begin); err != nil {
		t.Fatal(err)
	}
	for j, row := range via {
		damaged := append([]sample(nil), via[:j]...)
		damaged = append(damaged, via[j+1:]...)
		if err := compareSamples(direct, damaged, gaps, begin); err == nil {
			t.Fatalf("ignored loss of %v", row)
		}
	}
}
