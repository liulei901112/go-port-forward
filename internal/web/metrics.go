package web

import (
	"fmt"
	"net/http"
	"runtime"
	"strings"
	"time"

	"go-port-forward/internal/models"
)

var processStartedAt = time.Now()

func (h *handler) metrics(w http.ResponseWriter, _ *http.Request) {
	rules, stats, err := h.mgr.Snapshot()
	if err != nil {
		fail(w, http.StatusInternalServerError, err.Error())
		return
	}
	totals := h.mgr.StatsTotalsSnapshot()

	enabled, active, errored := 0, 0, 0
	for _, rule := range rules {
		if rule.Enabled {
			enabled++
		}
		if rule.Status == models.StatusActive {
			active++
		}
		if rule.Status == models.StatusError {
			errored++
		}
	}

	var b strings.Builder
	writeMetric := func(name, help, kind string, value interface{}) {
		fmt.Fprintf(&b, "# HELP %s %s\n# TYPE %s %s\n%s %v\n", name, help, name, kind, name, value)
	}
	writeMetric("gpf_uptime_seconds", "Process uptime in seconds.", "gauge", time.Since(processStartedAt).Seconds())
	writeMetric("gpf_goroutines", "Current goroutine count.", "gauge", runtime.NumGoroutine())
	writeMetric("gpf_rules_total", "Total forwarding rules.", "gauge", stats.TotalRules)
	writeMetric("gpf_rules_enabled", "Enabled forwarding rules.", "gauge", enabled)
	writeMetric("gpf_rules_active", "Active forwarding rules.", "gauge", active)
	writeMetric("gpf_rules_error", "Rules in error state.", "gauge", errored)
	writeMetric("gpf_bytes_in_total", "All-time inbound bytes.", "counter", totals.Global.BytesIn)
	writeMetric("gpf_bytes_out_total", "All-time outbound bytes.", "counter", totals.Global.BytesOut)
	writeMetric("gpf_connections_total", "All-time total connections.", "counter", totals.Global.Conns)
	writeMetric("gpf_active_connections", "Current active connections.", "gauge", activeConnections(rules))
	writeMetric("gpf_stats_write_failures_total", "Failed statistics write attempts.", "counter", h.mgr.StatsWriteFailures())
	writeMetric("gpf_stats_subscriber_drops_total", "Dropped SSE samples due to a full subscriber buffer.", "counter", h.mgr.StatsSubscriberDrops())
	writeMetric("gpf_stats_sample_interval_seconds", "Statistics sampling interval in seconds.", "gauge", h.mgr.StatsSampleInterval().Seconds())
	last := h.mgr.StatsLastSampleAt()
	lastUnix := int64(0)
	if !last.IsZero() {
		lastUnix = last.Unix()
	}
	writeMetric("gpf_stats_last_sample_timestamp_seconds", "Unix timestamp of the last successful statistics sample.", "gauge", lastUnix)

	b.WriteString("# HELP gpf_rule_bytes_in_total All-time inbound bytes per rule.\n# TYPE gpf_rule_bytes_in_total counter\n")
	for _, rule := range rules {
		fmt.Fprintf(&b, "gpf_rule_bytes_in_total{id=\"%s\",rule=\"%s\"} %d\n", escapeLabel(rule.ID), escapeLabel(rule.Name), totals.Rules[rule.ID].BytesIn)
	}
	b.WriteString("# HELP gpf_rule_bytes_out_total All-time outbound bytes per rule.\n# TYPE gpf_rule_bytes_out_total counter\n")
	for _, rule := range rules {
		fmt.Fprintf(&b, "gpf_rule_bytes_out_total{id=\"%s\",rule=\"%s\"} %d\n", escapeLabel(rule.ID), escapeLabel(rule.Name), totals.Rules[rule.ID].BytesOut)
	}
	b.WriteString("# HELP gpf_rule_connections_total All-time connections per rule.\n# TYPE gpf_rule_connections_total counter\n")
	for _, rule := range rules {
		fmt.Fprintf(&b, "gpf_rule_connections_total{id=\"%s\",rule=\"%s\"} %d\n", escapeLabel(rule.ID), escapeLabel(rule.Name), totals.Rules[rule.ID].Conns)
	}
	b.WriteString("# HELP gpf_rule_active_connections Current active connections per rule.\n# TYPE gpf_rule_active_connections gauge\n")
	for _, rule := range rules {
		fmt.Fprintf(&b, "gpf_rule_active_connections{id=\"%s\",rule=\"%s\"} %d\n", escapeLabel(rule.ID), escapeLabel(rule.Name), rule.ActiveConns)
	}

	w.Header().Set("Content-Type", "text/plain; version=0.0.4; charset=utf-8")
	w.Header().Set("Cache-Control", "no-store")
	_, _ = w.Write([]byte(b.String()))
}

func activeConnections(rules []*models.ForwardRule) int64 {
	var total int64
	for _, rule := range rules {
		total += rule.ActiveConns
	}
	return total
}

func escapeLabel(value string) string {
	value = strings.ReplaceAll(value, `\`, `\\`)
	value = strings.ReplaceAll(value, `"`, `\"`)
	value = strings.ReplaceAll(value, "\n", `\n`)
	return value
}
