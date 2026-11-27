package observability_test

import (
	"encoding/json"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"

	"github.com/gabihodoroaga/gke-fuse-cache/internal/metrics"
	"github.com/prometheus/client_golang/prometheus"
)

var fuseMetricRe = regexp.MustCompile(`fusecache_[a-zA-Z0-9_]+`)

func exportedMetricNames(t *testing.T) map[string]struct{} {
	t.Helper()
	reg := prometheus.NewRegistry()
	srv := metrics.NewServerMetrics(reg)
	cli := metrics.NewClientMetrics(reg)

	// Touch labeled metrics so Gather() includes all family names.
	srv.LeaseEvictionsTotal.WithLabelValues("ack_timeout").Inc()
	srv.MutationsTotal.WithLabelValues("put", "ok").Inc()
	srv.MetadataEntries.WithLabelValues("img").Set(1)
	cli.RPCLatencySecs.WithLabelValues("GetFile", "ok").Observe(0.001)
	cli.ResyncsTotal.WithLabelValues("incremental").Inc()

	families, err := reg.Gather()
	if err != nil {
		t.Fatalf("Gather: %v", err)
	}
	names := make(map[string]struct{}, len(families)*2)
	for _, f := range families {
		n := f.GetName()
		names[n] = struct{}{}
		names[n+"_bucket"] = struct{}{}
		names[n+"_count"] = struct{}{}
		names[n+"_sum"] = struct{}{}
	}
	return names
}

func assertKnownMetrics(t *testing.T, query string, known map[string]struct{}) {
	t.Helper()
	for _, m := range fuseMetricRe.FindAllString(query, -1) {
		if _, ok := known[m]; !ok {
			t.Fatalf("PromQL references unknown metric %q in query: %s", m, query)
		}
	}
}

func TestCloudMonitoringDashboardAndAlerts(t *testing.T) {
	known := exportedMetricNames(t)

	// 1. Validate Cloud Monitoring Dashboard JSON.
	rawDash, err := os.ReadFile("cloud-monitoring-dashboard.json")
	if err != nil {
		t.Fatalf("read dashboard: %v", err)
	}
	var dash struct {
		DisplayName string `json:"displayName"`
		GridLayout  struct {
			Columns string `json:"columns"`
			Widgets []struct {
				Title   string `json:"title"`
				XYChart struct {
					DataSets []struct {
						TimeSeriesQuery struct {
							PrometheusQuery string `json:"prometheusQuery"`
						} `json:"timeSeriesQuery"`
					} `json:"dataSets"`
				} `json:"xyChart"`
			} `json:"widgets"`
		} `json:"gridLayout"`
	}
	if err := json.Unmarshal(rawDash, &dash); err != nil {
		t.Fatalf("parse dashboard JSON: %v", err)
	}
	if dash.DisplayName == "" || dash.GridLayout.Columns == "" || len(dash.GridLayout.Widgets) < 6 {
		t.Fatalf("unexpected dashboard structure: name=%q cols=%q widgets=%d", dash.DisplayName, dash.GridLayout.Columns, len(dash.GridLayout.Widgets))
	}
	for _, w := range dash.GridLayout.Widgets {
		if w.Title == "" || len(w.XYChart.DataSets) == 0 {
			t.Fatalf("widget missing title or dataSets: %+v", w)
		}
		for _, ds := range w.XYChart.DataSets {
			q := strings.TrimSpace(ds.TimeSeriesQuery.PrometheusQuery)
			if q == "" {
				t.Fatalf("widget %q has empty prometheusQuery", w.Title)
			}
			assertKnownMetrics(t, q, known)
		}
	}

	// 2. Validate Alert Policy JSON files.
	alertFiles, err := filepath.Glob("alerts/*.json")
	if err != nil || len(alertFiles) != 5 {
		t.Fatalf("expected 5 alert files, got %v (err=%v)", alertFiles, err)
	}
	for _, af := range alertFiles {
		raw, err := os.ReadFile(af)
		if err != nil {
			t.Fatalf("read %s: %v", af, err)
		}
		var pol struct {
			DisplayName string `json:"displayName"`
			Combiner    string `json:"combiner"`
			Conditions  []struct {
				DisplayName                    string `json:"displayName"`
				ConditionPrometheusQueryLanguage struct {
					Query    string `json:"query"`
					Duration string `json:"duration"`
				} `json:"conditionPrometheusQueryLanguage"`
			} `json:"conditions"`
		}
		if err := json.Unmarshal(raw, &pol); err != nil {
			t.Fatalf("parse %s: %v", af, err)
		}
		if pol.DisplayName == "" || pol.Combiner == "" || len(pol.Conditions) == 0 {
			t.Fatalf("invalid policy %s: %+v", af, pol)
		}
		for _, c := range pol.Conditions {
			q := strings.TrimSpace(c.ConditionPrometheusQueryLanguage.Query)
			if q == "" || c.ConditionPrometheusQueryLanguage.Duration == "" {
				t.Fatalf("policy %s condition %q missing query or duration", af, c.DisplayName)
			}
			assertKnownMetrics(t, q, known)
		}
	}
}
