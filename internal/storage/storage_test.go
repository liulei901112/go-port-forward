package storage

import (
	"path/filepath"
	"testing"
	"time"

	"go-port-forward/internal/models"
	"go-port-forward/pkg/serializer/json"
	bolt "go.etcd.io/bbolt"
)

func TestSaveRuleScrubsRuntimeFields(t *testing.T) {
	store, err := Open(filepath.Join(t.TempDir(), "rules.db"))
	if err != nil {
		t.Fatalf("open store: %v", err)
	}
	defer store.Close()

	rule := &models.ForwardRule{
		ID:          "rule-1",
		Name:        "test",
		Protocol:    models.ProtocolTCP,
		ListenAddr:  "127.0.0.1",
		ListenPort:  8080,
		TargetAddr:  "127.0.0.1",
		TargetPort:  9090,
		Enabled:     true,
		CreatedAt:   time.Now(),
		UpdatedAt:   time.Now(),
		Status:      models.StatusActive,
		ErrorMsg:    "boom",
		BytesIn:     123,
		BytesOut:    456,
		ActiveConns: 7,
		TotalConns:  8,
	}
	if err := store.SaveRule(rule); err != nil {
		t.Fatalf("save rule: %v", err)
	}

	bs := store.(*boltStore)
	var persisted models.ForwardRule
	if err := bs.db.View(func(tx *bolt.Tx) error {
		data := tx.Bucket(rulesBucket).Get([]byte(rule.ID))
		return json.Unmarshal(data, &persisted)
	}); err != nil {
		t.Fatalf("read raw rule: %v", err)
	}

	assertTransientStateScrubbed(t, &persisted)
	assertTrafficStatePreserved(t, &persisted, rule)

	loaded, err := store.GetRule(rule.ID)
	if err != nil {
		t.Fatalf("get rule: %v", err)
	}
	assertTransientStateScrubbed(t, loaded)
	assertTrafficStatePreserved(t, loaded, rule)

	list, err := store.ListRules()
	if err != nil {
		t.Fatalf("list rules: %v", err)
	}
	if len(list) != 1 {
		t.Fatalf("list length = %d, want 1", len(list))
	}
	assertTransientStateScrubbed(t, list[0])
	assertTrafficStatePreserved(t, list[0], rule)
}

func assertTransientStateScrubbed(t *testing.T, rule *models.ForwardRule) {
	t.Helper()
	if rule.Status != "" || rule.ErrorMsg != "" {
		t.Fatalf("transient runtime fields should be scrubbed: %+v", rule)
	}
}

func assertTrafficStatePreserved(t *testing.T, got, want *models.ForwardRule) {
	t.Helper()
	if got.BytesIn != want.BytesIn || got.BytesOut != want.BytesOut || got.ActiveConns != want.ActiveConns || got.TotalConns != want.TotalConns {
		t.Fatalf("traffic counters changed unexpectedly: got=%+v want=%+v", got, want)
	}
}

func TestRecordAndQueryStatsAcrossBuckets(t *testing.T) {
	store, err := Open(filepath.Join(t.TempDir(), "stats.db"))
	if err != nil {
		t.Fatalf("open store: %v", err)
	}
	defer store.Close()

	base := time.Date(2026, 12, 4, 10, 0, 0, 0, time.UTC)
	sample := models.StatsSample{
		Time:        base,
		BytesIn:     120,
		BytesOut:    240,
		Conns:       3,
		ActiveConns: 7,
		Rules: []models.RuleStatsDelta{
			{ID: "r1", Name: "rule-1", BytesIn: 120, BytesOut: 240, Conns: 3},
		},
	}
	if err := store.RecordStats(sample); err != nil {
		t.Fatalf("record stats: %v", err)
	}
	sample.BytesIn, sample.BytesOut, sample.Conns, sample.ActiveConns = 30, 60, 1, 2
	sample.Rules[0].BytesIn, sample.Rules[0].BytesOut, sample.Rules[0].Conns = 30, 60, 1
	if err := store.RecordStats(sample); err != nil {
		t.Fatalf("record second sample: %v", err)
	}

	for _, tc := range []struct {
		granularity models.StatsGranularity
		wantIn      int64
		wantActive  int64
	}{
		{models.StatsGranularityTenSecond, 150, 7},
		{models.StatsGranularityMinute, 150, 7},
		{models.StatsGranularityHour, 150, 7},
		{models.StatsGranularityDay, 150, 7},
	} {
		rows, err := store.QueryStats(base.Add(-time.Hour), base.Add(time.Hour), tc.granularity, 0)
		if err != nil {
			t.Fatalf("query %s: %v", tc.granularity, err)
		}
		if len(rows) != 1 {
			t.Fatalf("query %s rows = %d, want 1", tc.granularity, len(rows))
		}
		if rows[0].BytesIn != tc.wantIn || rows[0].BytesOut != 300 || rows[0].Conns != 4 {
			t.Fatalf("query %s unexpected row: %+v", tc.granularity, rows[0])
		}
		if rows[0].ActiveConns != tc.wantActive {
			t.Fatalf("query %s active = %d, want %d", tc.granularity, rows[0].ActiveConns, tc.wantActive)
		}
		if len(rows[0].Rules) != 1 || rows[0].Rules[0].BytesIn != tc.wantIn {
			t.Fatalf("query %s rule breakdown: %+v", tc.granularity, rows[0].Rules)
		}
	}

	totals, err := store.LoadTotals()
	if err != nil {
		t.Fatalf("load totals: %v", err)
	}
	if totals.Global.BytesIn != 150 || totals.Global.BytesOut != 300 || totals.Global.Conns != 4 {
		t.Fatalf("unexpected global totals: %+v", totals.Global)
	}
	if totals.Rules["r1"].BytesIn != 150 || totals.Rules["r1"].BytesOut != 300 || totals.Rules["r1"].Conns != 4 {
		t.Fatalf("unexpected rule totals: %+v", totals.Rules["r1"])
	}
}

func TestStatsRetentionRemovesBucketsOlderThanOneYear(t *testing.T) {
	store, err := Open(filepath.Join(t.TempDir(), "retention.db"))
	if err != nil {
		t.Fatalf("open store: %v", err)
	}
	defer store.Close()

	old := time.Now().Add(-400 * 24 * time.Hour)
	if err := store.RecordStats(models.StatsSample{Time: old, BytesIn: 1, BytesOut: 1, Conns: 1}); err != nil {
		t.Fatalf("record old sample: %v", err)
	}
	bs := store.(*boltStore)
	bs.lastCleanup = time.Time{}
	if err := bs.db.Update(func(tx *bolt.Tx) error {
		return bs.cleanupExpiredLocked(tx, time.Now())
	}); err != nil {
		t.Fatalf("cleanup: %v", err)
	}
	for _, g := range []models.StatsGranularity{models.StatsGranularityTenSecond, models.StatsGranularityMinute, models.StatsGranularityHour, models.StatsGranularityDay} {
		rows, err := store.QueryStats(old.Add(-time.Hour), old.Add(time.Hour), g, 0)
		if err != nil {
			t.Fatalf("query %s: %v", g, err)
		}
		if len(rows) != 0 {
			t.Fatalf("%s bucket was not pruned: %+v", g, rows)
		}
	}
}

func TestDeleteRuleStatsKeepsGlobalTotals(t *testing.T) {
	store, err := Open(filepath.Join(t.TempDir(), "delete-stats.db"))
	if err != nil {
		t.Fatalf("open store: %v", err)
	}
	defer store.Close()

	if err := store.RecordStats(models.StatsSample{
		Time: time.Now(), BytesIn: 5, BytesOut: 6, Conns: 1,
		Rules: []models.RuleStatsDelta{{ID: "r1", BytesIn: 5, BytesOut: 6, Conns: 1}},
	}); err != nil {
		t.Fatalf("record stats: %v", err)
	}
	if err := store.DeleteRuleStats("r1"); err != nil {
		t.Fatalf("delete rule stats: %v", err)
	}
	totals, err := store.LoadTotals()
	if err != nil {
		t.Fatalf("load totals: %v", err)
	}
	if totals.Global.BytesIn != 5 {
		t.Fatalf("global totals changed: %+v", totals.Global)
	}
	if _, ok := totals.Rules["r1"]; ok {
		t.Fatalf("rule totals should be deleted: %+v", totals.Rules)
	}
}

func TestQueryStatsAggregatesWiderBuckets(t *testing.T) {
	store, err := Open(filepath.Join(t.TempDir(), "aggregate.db"))
	if err != nil {
		t.Fatalf("open store: %v", err)
	}
	defer store.Close()

	base := time.Date(2026, 12, 4, 10, 0, 0, 0, time.UTC)
	for i := 0; i < 6; i++ {
		ts := base.Add(time.Duration(i) * 10 * time.Second)
		if err := store.RecordStats(models.StatsSample{
			Time: ts, BytesIn: 10, BytesOut: 20, Conns: 1, ActiveConns: int64(i + 1),
			Rules: []models.RuleStatsDelta{
				{ID: "r1", Name: "rule-1", BytesIn: 10, BytesOut: 20, Conns: 1, ActiveConns: int64(i + 1)},
				{ID: "r2", Name: "rule-2", BytesIn: 5, BytesOut: 5, Conns: 1},
			},
		}); err != nil {
			t.Fatalf("record sample %d: %v", i, err)
		}
	}

	rows, err := store.QueryStats(base.Add(-time.Minute), base.Add(time.Minute), models.StatsGranularityTenSecond, 60)
	if err != nil {
		t.Fatalf("query aggregated: %v", err)
	}
	if len(rows) != 1 {
		t.Fatalf("aggregated rows = %d, want 1: %+v", len(rows), rows)
	}
	row := rows[0]
	if row.BytesIn != 60 || row.BytesOut != 120 || row.Conns != 6 {
		t.Fatalf("aggregated counters wrong: %+v", row)
	}
	if row.ActiveConns != 6 {
		t.Fatalf("aggregated active conns = %d, want 6", row.ActiveConns)
	}
	if row.Time.Unix()%60 != 0 {
		t.Fatalf("aggregated row time not aligned: %v", row.Time)
	}
	byID := make(map[string]models.RuleStatsDelta, len(row.Rules))
	for _, delta := range row.Rules {
		byID[delta.ID] = delta
	}
	if byID["r1"].BytesIn != 60 || byID["r1"].ActiveConns != 6 {
		t.Fatalf("r1 aggregation wrong: %+v", byID["r1"])
	}
	if byID["r2"].BytesIn != 30 || byID["r2"].Conns != 6 {
		t.Fatalf("r2 aggregation wrong: %+v", byID["r2"])
	}

	native, err := store.QueryStats(base.Add(-time.Minute), base.Add(time.Minute), models.StatsGranularityTenSecond, 0)
	if err != nil {
		t.Fatalf("query native: %v", err)
	}
	if len(native) != 6 {
		t.Fatalf("native rows = %d, want 6", len(native))
	}
}

func TestRecordStatsSkipsIdleRules(t *testing.T) {
	store, err := Open(filepath.Join(t.TempDir(), "idle.db"))
	if err != nil {
		t.Fatalf("open store: %v", err)
	}
	defer store.Close()

	base := time.Date(2026, 12, 4, 10, 0, 0, 0, time.UTC)
	if err := store.RecordStats(models.StatsSample{
		Time: base, BytesIn: 10, BytesOut: 20, Conns: 1,
		Rules: []models.RuleStatsDelta{
			{ID: "idle", Name: "idle"},
			{ID: "busy", Name: "busy", BytesIn: 10, BytesOut: 20, Conns: 1},
		},
	}); err != nil {
		t.Fatalf("record stats: %v", err)
	}
	for _, g := range []models.StatsGranularity{models.StatsGranularityTenSecond, models.StatsGranularityMinute, models.StatsGranularityHour, models.StatsGranularityDay} {
		rows, err := store.QueryStats(base.Add(-time.Hour), base.Add(time.Hour), g, 0)
		if err != nil {
			t.Fatalf("query %s: %v", g, err)
		}
		if len(rows) != 1 {
			t.Fatalf("%s rows = %d, want 1", g, len(rows))
		}
		if len(rows[0].Rules) != 1 || rows[0].Rules[0].ID != "busy" {
			t.Fatalf("%s idle rule should be skipped: %+v", g, rows[0].Rules)
		}
	}
}
