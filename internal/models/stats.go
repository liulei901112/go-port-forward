package models

import (
	"fmt"
	"strings"
	"time"
)

// StatsRange identifies a supported statistics query window.
type StatsRange string

const (
	StatsRange15M StatsRange = "15m"
	StatsRange1H  StatsRange = "1h"
	StatsRange1D  StatsRange = "1d"
	StatsRange3D  StatsRange = "3d"
	StatsRange7D  StatsRange = "7d"
	StatsRange30D StatsRange = "30d"
	StatsRange90D StatsRange = "90d"
	StatsRange1Y  StatsRange = "1y" // legacy API range, no longer shown in the UI
)

// StatsGranularity is the time bucket size used to store/query statistics.
type StatsGranularity string

const (
	StatsGranularityTenSecond StatsGranularity = "10s"
	StatsGranularityMinute    StatsGranularity = "minute"
	StatsGranularityHour      StatsGranularity = "hour"
	StatsGranularityDay       StatsGranularity = "day"
)

// StatsRangeWindow describes how a query range maps to storage.
type StatsRangeWindow struct {
	Range StatsRange
	// Granularity is the storage layer the rows are read from.
	Granularity StatsGranularity
	Duration    time.Duration
	// BucketSeconds is the width of the buckets returned to clients. When it
	// differs from the storage layer width, rows are aggregated server-side.
	BucketSeconds int64
}

// ParseStatsRange resolves a range string into its query window.
func ParseStatsRange(s string) (StatsRangeWindow, error) {
	switch StatsRange(strings.ToLower(strings.TrimSpace(s))) {
	case StatsRange15M:
		return StatsRangeWindow{StatsRange15M, StatsGranularityTenSecond, 15 * time.Minute, 10}, nil
	case StatsRange1H:
		return StatsRangeWindow{StatsRange1H, StatsGranularityMinute, time.Hour, 60}, nil
	case StatsRange1D:
		return StatsRangeWindow{StatsRange1D, StatsGranularityMinute, 24 * time.Hour, 300}, nil
	case StatsRange3D:
		return StatsRangeWindow{StatsRange3D, StatsGranularityHour, 72 * time.Hour, 3600}, nil
	case StatsRange7D:
		return StatsRangeWindow{StatsRange7D, StatsGranularityHour, 7 * 24 * time.Hour, 3600}, nil
	case StatsRange30D:
		return StatsRangeWindow{StatsRange30D, StatsGranularityHour, 30 * 24 * time.Hour, 21600}, nil
	case StatsRange90D:
		return StatsRangeWindow{StatsRange90D, StatsGranularityDay, 90 * 24 * time.Hour, 86400}, nil
	case StatsRange1Y:
		return StatsRangeWindow{StatsRange1Y, StatsGranularityDay, 365 * 24 * time.Hour, 86400}, nil
	default:
		return StatsRangeWindow{}, fmt.Errorf("unsupported stats range %q | 不支持的统计范围 %q", s, s)
	}
}

// BucketSeconds returns the number of seconds in a storage bucket.
func (g StatsGranularity) BucketSeconds() int64 {
	switch g {
	case StatsGranularityTenSecond:
		return 10
	case StatsGranularityMinute:
		return 60
	case StatsGranularityHour:
		return 3600
	case StatsGranularityDay:
		return 86400
	default:
		return 0
	}
}

// RuleStatsDelta is the traffic produced by one rule during a sampling period.
type RuleStatsDelta struct {
	ID          string `json:"id"`
	Name        string `json:"name,omitempty"`
	BytesIn     int64  `json:"bytes_in"`
	BytesOut    int64  `json:"bytes_out"`
	Conns       int64  `json:"conns"`
	ActiveConns int64  `json:"active_conns"`
}

// StatsSample is one polling sample written by the forward manager.
type StatsSample struct {
	Time        time.Time        `json:"time"`
	BytesIn     int64            `json:"bytes_in"`
	BytesOut    int64            `json:"bytes_out"`
	Conns       int64            `json:"conns"`
	ActiveConns int64            `json:"active_conns"`
	Rules       []RuleStatsDelta `json:"rules"`
}

// StatsBucketRow is one persisted time bucket.
type StatsBucketRow struct {
	Time        time.Time        `json:"time"`
	BytesIn     int64            `json:"bytes_in"`
	BytesOut    int64            `json:"bytes_out"`
	Conns       int64            `json:"conns"`
	ActiveConns int64            `json:"active_conns"`
	Rules       []RuleStatsDelta `json:"rules,omitempty"`
}

// StatsTotals holds all-time accumulated counters.
type StatsTotals struct {
	BytesIn  int64 `json:"bytes_in"`
	BytesOut int64 `json:"bytes_out"`
	Conns    int64 `json:"total_conns"`
}

// StatsTotalsSnapshot contains the global and per-rule all-time counters.
type StatsTotalsSnapshot struct {
	Global StatsTotals
	Rules  map[string]StatsTotals
}

// StatsSummary aggregates a range query result.
type StatsSummary struct {
	BytesIn          int64   `json:"bytes_in"`
	BytesOut         int64   `json:"bytes_out"`
	TotalBytes       int64   `json:"total_bytes"`
	Conns            int64   `json:"conns"`
	ActiveConns      int64   `json:"active_conns"`
	PeakBytesInRate  float64 `json:"peak_bytes_in_rate"`
	PeakBytesOutRate float64 `json:"peak_bytes_out_rate"`
}

// RuleStatsSummary is a per-rule aggregation for the selected range.
type RuleStatsSummary struct {
	ID          string `json:"id"`
	Name        string `json:"name"`
	BytesIn     int64  `json:"bytes_in"`
	BytesOut    int64  `json:"bytes_out"`
	TotalBytes  int64  `json:"total_bytes"`
	Conns       int64  `json:"total_conns"`
	ActiveConns int64  `json:"active_conns"`
}

// StatsHistoryResponse is the payload returned by /api/stats/history.
type StatsHistoryResponse struct {
	Range       StatsRange         `json:"range"`
	Granularity StatsGranularity   `json:"granularity"`
	RuleID      string             `json:"rule_id,omitempty"`
	RuleName    string             `json:"rule_name,omitempty"`
	From        time.Time          `json:"from"`
	To          time.Time          `json:"to"`
	BucketSecs  int64              `json:"bucket_seconds"`
	Summary     StatsSummary       `json:"summary"`
	Series      []StatsBucketRow   `json:"series"`
	Rules       []RuleStatsSummary `json:"rules"`
	Cumulative  StatsTotals        `json:"cumulative"`
}

// AlertStatus is returned by /api/alerts/status.
type AlertStatus struct {
	LastFired                  map[string]time.Time `json:"last_fired"`
	IntervalSeconds            int                  `json:"interval_seconds"`
	CooldownSeconds            int                  `json:"cooldown_seconds"`
	ErrorRulesThreshold        int                  `json:"error_rules_threshold"`
	ActiveConnectionsThreshold int                  `json:"active_connections_threshold"`
	TrafficRateMBThreshold     int                  `json:"traffic_rate_mb_threshold"`
	Enabled                    bool                 `json:"enabled"`
	WebhookConfigured          bool                 `json:"webhook_configured"`
}
