package models

import (
	"testing"
	"time"
)

func TestParseStatsRange(t *testing.T) {
	cases := []struct {
		in       string
		duration time.Duration
		gran     StatsGranularity
		bucket   int64
		points   int64
	}{
		{"15m", 15 * time.Minute, StatsGranularityTenSecond, 10, 90},
		{"1h", time.Hour, StatsGranularityMinute, 60, 60},
		{"1d", 24 * time.Hour, StatsGranularityMinute, 300, 288},
		{"3d", 72 * time.Hour, StatsGranularityHour, 3600, 72},
		{"7d", 7 * 24 * time.Hour, StatsGranularityHour, 3600, 168},
		{"30d", 30 * 24 * time.Hour, StatsGranularityHour, 21600, 120},
		{"90d", 90 * 24 * time.Hour, StatsGranularityDay, 86400, 90},
		{"1y", 365 * 24 * time.Hour, StatsGranularityDay, 86400, 365},
	}
	for _, tc := range cases {
		window, err := ParseStatsRange(tc.in)
		if err != nil {
			t.Fatalf("ParseStatsRange(%q) error: %v", tc.in, err)
		}
		if window.Duration != tc.duration {
			t.Fatalf("%s duration = %v, want %v", tc.in, window.Duration, tc.duration)
		}
		if window.Granularity != tc.gran {
			t.Fatalf("%s granularity = %v, want %v", tc.in, window.Granularity, tc.gran)
		}
		if window.BucketSeconds != tc.bucket {
			t.Fatalf("%s bucket = %d, want %d", tc.in, window.BucketSeconds, tc.bucket)
		}
		if window.Granularity.BucketSeconds() > window.BucketSeconds {
			t.Fatalf("%s output bucket is finer than its storage layer", tc.in)
		}
		if got := int64(window.Duration/time.Second) / window.BucketSeconds; got != tc.points {
			t.Fatalf("%s points = %d, want %d", tc.in, got, tc.points)
		}
	}
}

func TestParseStatsRangeNormalizesInput(t *testing.T) {
	window, err := ParseStatsRange(" 15M ")
	if err != nil {
		t.Fatalf("ParseStatsRange with spaces/uppercase: %v", err)
	}
	if window.Range != StatsRange15M {
		t.Fatalf("range = %q, want %q", window.Range, StatsRange15M)
	}
}

func TestParseStatsRangeRejectsUnsupported(t *testing.T) {
	for _, in := range []string{"", "5m", "2d", "365d"} {
		if _, err := ParseStatsRange(in); err == nil {
			t.Fatalf("ParseStatsRange(%q) should fail", in)
		}
	}
}

func TestStatsGranularityBucketSeconds(t *testing.T) {
	for gran, want := range map[StatsGranularity]int64{
		StatsGranularityTenSecond: 10,
		StatsGranularityMinute:    60,
		StatsGranularityHour:      3600,
		StatsGranularityDay:       86400,
	} {
		if got := gran.BucketSeconds(); got != want {
			t.Fatalf("%s BucketSeconds = %d, want %d", gran, got, want)
		}
	}
	if got := StatsGranularity("unknown").BucketSeconds(); got != 0 {
		t.Fatalf("unknown granularity = %d, want 0", got)
	}
}
