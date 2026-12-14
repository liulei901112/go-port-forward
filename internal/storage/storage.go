package storage

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"go-port-forward/internal/models"
	"go-port-forward/pkg/serializer/json"
	"io"
	"sort"
	"sync"
	"time"

	bolt "go.etcd.io/bbolt"
)

var (
	rulesBucket          = []byte("rules")
	statsTenSecondBucket = []byte("stats_10s")
	statsMinuteBucket    = []byte("stats_minute")
	statsHourBucket      = []byte("stats_hour")
	statsDayBucket       = []byte("stats_day")
	statsTotalsBucket    = []byte("stats_totals")
)

const (
	globalStatsKey     = "__global__"
	tenSecondRetention = 3 * time.Hour
	minuteRetention    = 8 * 24 * time.Hour
	hourRetention      = 91 * 24 * time.Hour
	dayRetention       = 366 * 24 * time.Hour
	statsCleanupEvery  = time.Minute
)

// ErrRuleNotFound indicates the requested rule does not exist in storage.
var ErrRuleNotFound = errors.New("rule not found")

// StatsOptions controls how long each statistics granularity is retained.
type StatsOptions struct {
	TenSecondRetention time.Duration
	MinuteRetention    time.Duration
	HourRetention      time.Duration
	DayRetention       time.Duration
}

// DefaultStatsOptions matches the original hard-coded retention windows.
func DefaultStatsOptions() StatsOptions {
	return StatsOptions{
		TenSecondRetention: tenSecondRetention,
		MinuteRetention:    minuteRetention,
		HourRetention:      hourRetention,
		DayRetention:       dayRetention,
	}
}

func (o StatsOptions) normalized() StatsOptions {
	def := DefaultStatsOptions()
	if o.TenSecondRetention <= 0 {
		o.TenSecondRetention = def.TenSecondRetention
	}
	if o.MinuteRetention <= 0 {
		o.MinuteRetention = def.MinuteRetention
	}
	if o.HourRetention <= 0 {
		o.HourRetention = def.HourRetention
	}
	if o.DayRetention <= 0 {
		o.DayRetention = def.DayRetention
	}
	if o.MinuteRetention < o.TenSecondRetention {
		o.MinuteRetention = o.TenSecondRetention
	}
	if o.HourRetention < o.MinuteRetention {
		o.HourRetention = o.MinuteRetention
	}
	if o.DayRetention < o.HourRetention {
		o.DayRetention = o.HourRetention
	}
	return o
}

// Store provides persistent storage for forwarding rules.
type Store interface {
	ListRules() ([]*models.ForwardRule, error)
	GetRule(id string) (*models.ForwardRule, error)
	SaveRule(rule *models.ForwardRule) error
	DeleteRule(id string) error
	RecordStats(sample models.StatsSample) error
	QueryStats(from, to time.Time, granularity models.StatsGranularity, bucketSeconds int64) ([]models.StatsBucketRow, error)
	LoadTotals() (models.StatsTotalsSnapshot, error)
	DeleteRuleStats(ruleID string) error
	Backup(w io.Writer) error
	Close() error
}

type boltStore struct {
	db           *bolt.DB
	statsMu      sync.Mutex
	lastCleanup  time.Time
	statsOptions StatsOptions
}

// Open opens (or creates) the bbolt database at path with default retention.
func Open(path string) (Store, error) {
	return OpenWithOptions(path, DefaultStatsOptions())
}

// OpenWithOptions opens the database and applies custom statistics retention.
func OpenWithOptions(path string, options StatsOptions) (Store, error) {
	db, err := bolt.Open(path, 0o600, &bolt.Options{Timeout: 2 * time.Second})
	if err != nil {
		return nil, fmt.Errorf("storage: open %s: %w", path, err)
	}
	// Ensure buckets exist
	if err = db.Update(func(tx *bolt.Tx) error {
		for _, name := range [][]byte{rulesBucket, statsTenSecondBucket, statsMinuteBucket, statsHourBucket, statsDayBucket, statsTotalsBucket} {
			if _, err := tx.CreateBucketIfNotExists(name); err != nil {
				return err
			}
		}
		return nil
	}); err != nil {
		_ = db.Close()
		return nil, err
	}
	return &boltStore{db: db, statsOptions: options.normalized()}, nil
}

func (s *boltStore) ListRules() ([]*models.ForwardRule, error) {
	var rules []*models.ForwardRule
	err := s.db.View(func(tx *bolt.Tx) error {
		b := tx.Bucket(rulesBucket)
		return b.ForEach(func(_, v []byte) error {
			var r models.ForwardRule
			if err := json.Unmarshal(v, &r); err != nil {
				return err
			}
			scrubRuntimeFields(&r)
			rules = append(rules, &r)
			return nil
		})
	})
	return rules, err
}

func (s *boltStore) GetRule(id string) (*models.ForwardRule, error) {
	var rule models.ForwardRule
	err := s.db.View(func(tx *bolt.Tx) error {
		v := tx.Bucket(rulesBucket).Get([]byte(id))
		if v == nil {
			return fmt.Errorf("%w: %s", ErrRuleNotFound, id)
		}
		if err := json.Unmarshal(v, &rule); err != nil {
			return err
		}
		scrubRuntimeFields(&rule)
		return nil
	})
	if err != nil {
		return nil, err
	}
	return &rule, nil
}

func (s *boltStore) SaveRule(rule *models.ForwardRule) error {
	return s.db.Update(func(tx *bolt.Tx) error {
		persisted := *rule
		scrubRuntimeFields(&persisted)
		data, err := json.Marshal(&persisted)
		if err != nil {
			return err
		}
		return tx.Bucket(rulesBucket).Put([]byte(rule.ID), data)
	})
}

func (s *boltStore) DeleteRule(id string) error {
	return s.db.Update(func(tx *bolt.Tx) error {
		b := tx.Bucket(rulesBucket)
		if b.Get([]byte(id)) == nil {
			return fmt.Errorf("%w: %s", ErrRuleNotFound, id)
		}
		return b.Delete([]byte(id))
	})
}

func scrubRuntimeFields(rule *models.ForwardRule) {
	if rule == nil {
		return
	}
	rule.Status = ""
	rule.ErrorMsg = ""
}

// --- statistics storage ---

type statsBucketSpec struct {
	name      []byte
	seconds   int64
	retention time.Duration
}

func (s *boltStore) statsBucketSpecs() []statsBucketSpec {
	return []statsBucketSpec{
		{statsTenSecondBucket, models.StatsGranularityTenSecond.BucketSeconds(), s.statsOptions.TenSecondRetention},
		{statsMinuteBucket, models.StatsGranularityMinute.BucketSeconds(), s.statsOptions.MinuteRetention},
		{statsHourBucket, models.StatsGranularityHour.BucketSeconds(), s.statsOptions.HourRetention},
		{statsDayBucket, models.StatsGranularityDay.BucketSeconds(), s.statsOptions.DayRetention},
	}
}

func encodeBucketKey(index int64) []byte {
	key := make([]byte, 8)
	binary.BigEndian.PutUint64(key, uint64(index))
	return key
}

func decodeBucketKey(key []byte) int64 {
	if len(key) != 8 {
		return 0
	}
	return int64(binary.BigEndian.Uint64(key))
}

// RecordStats writes one sample into all time buckets and updates all-time counters.
func (s *boltStore) RecordStats(sample models.StatsSample) error {
	if sample.Time.IsZero() {
		sample.Time = time.Now()
	}
	s.statsMu.Lock()
	defer s.statsMu.Unlock()

	return s.db.Update(func(tx *bolt.Tx) error {
		for _, spec := range s.statsBucketSpecs() {
			if err := s.writeBucketRow(tx, spec, sample); err != nil {
				return err
			}
		}
		if err := addTotals(tx, globalStatsKey, sample.BytesIn, sample.BytesOut, sample.Conns); err != nil {
			return err
		}
		for _, r := range sample.Rules {
			if r.ID == "" {
				continue
			}
			if err := addTotals(tx, r.ID, r.BytesIn, r.BytesOut, r.Conns); err != nil {
				return err
			}
		}
		return s.cleanupExpiredLocked(tx, time.Now())
	})
}

func (s *boltStore) writeBucketRow(tx *bolt.Tx, spec statsBucketSpec, sample models.StatsSample) error {
	b := tx.Bucket(spec.name)
	key := encodeBucketKey(sample.Time.Unix() / spec.seconds)

	var row models.StatsBucketRow
	if data := b.Get(key); data != nil {
		if err := json.Unmarshal(data, &row); err != nil {
			return err
		}
	}
	row.BytesIn += sample.BytesIn
	row.BytesOut += sample.BytesOut
	row.Conns += sample.Conns
	if sample.ActiveConns > row.ActiveConns {
		row.ActiveConns = sample.ActiveConns
	}
	byID := make(map[string]models.RuleStatsDelta, len(row.Rules)+len(sample.Rules))
	for _, existing := range row.Rules {
		byID[existing.ID] = existing
	}
	for _, delta := range sample.Rules {
		if delta.ID == "" {
			continue
		}
		// Skip idle rules so stored rows stay small.
		if delta.BytesIn == 0 && delta.BytesOut == 0 && delta.Conns == 0 && delta.ActiveConns == 0 {
			continue
		}
		merged := byID[delta.ID]
		merged.ID = delta.ID
		if delta.Name != "" {
			merged.Name = delta.Name
		}
		merged.BytesIn += delta.BytesIn
		merged.BytesOut += delta.BytesOut
		merged.Conns += delta.Conns
		if delta.ActiveConns > merged.ActiveConns {
			merged.ActiveConns = delta.ActiveConns
		}
		byID[delta.ID] = merged
	}
	row.Rules = make([]models.RuleStatsDelta, 0, len(byID))
	for _, delta := range byID {
		row.Rules = append(row.Rules, delta)
	}
	sort.Slice(row.Rules, func(i, j int) bool { return row.Rules[i].ID < row.Rules[j].ID })

	data, err := json.Marshal(&row)
	if err != nil {
		return err
	}
	return b.Put(key, data)
}

func addTotals(tx *bolt.Tx, key string, bytesIn, bytesOut, conns int64) error {
	b := tx.Bucket(statsTotalsBucket)
	var totals models.StatsTotals
	if data := b.Get([]byte(key)); data != nil {
		if err := json.Unmarshal(data, &totals); err != nil {
			return err
		}
	}
	totals.BytesIn += bytesIn
	totals.BytesOut += bytesOut
	totals.Conns += conns
	data, err := json.Marshal(&totals)
	if err != nil {
		return err
	}
	return b.Put([]byte(key), data)
}

// cleanupExpiredLocked prunes buckets older than their retention window.
func (s *boltStore) cleanupExpiredLocked(tx *bolt.Tx, now time.Time) error {
	if !s.lastCleanup.IsZero() && now.Sub(s.lastCleanup) < statsCleanupEvery {
		return nil
	}
	s.lastCleanup = now
	for _, spec := range s.statsBucketSpecs() {
		cutoff := now.Add(-spec.retention).Unix() / spec.seconds
		b := tx.Bucket(spec.name)
		var expired [][]byte
		c := b.Cursor()
		for k, _ := c.First(); k != nil; k, _ = c.Next() {
			if decodeBucketKey(k) >= cutoff {
				break
			}
			expired = append(expired, bytes.Clone(k))
		}
		for _, key := range expired {
			if err := b.Delete(key); err != nil {
				return err
			}
		}
	}
	return nil
}

// QueryStats returns persisted rows in [from, to] at the requested granularity.
// When bucketSeconds is larger than the storage bucket width the rows are
// merged server-side (bytes/conns summed, active connections maxed).
func (s *boltStore) QueryStats(from, to time.Time, granularity models.StatsGranularity, bucketSeconds int64) ([]models.StatsBucketRow, error) {
	seconds := granularity.BucketSeconds()
	if seconds <= 0 {
		return nil, fmt.Errorf("unsupported stats granularity %q", granularity)
	}
	bucketName, ok := statsBucketName(granularity)
	if !ok {
		return nil, fmt.Errorf("unsupported stats granularity %q", granularity)
	}
	if bucketSeconds < seconds {
		bucketSeconds = seconds
	}
	start, end := from.Unix()/seconds, to.Unix()/seconds
	rows := make([]models.StatsBucketRow, 0)
	err := s.db.View(func(tx *bolt.Tx) error {
		b := tx.Bucket(bucketName)
		if b == nil {
			return nil
		}
		c := b.Cursor()
		for k, v := c.Seek(encodeBucketKey(start)); k != nil && decodeBucketKey(k) <= end; k, v = c.Next() {
			var row models.StatsBucketRow
			if err := json.Unmarshal(v, &row); err != nil {
				return err
			}
			row.Time = time.Unix(decodeBucketKey(k)*seconds, 0).UTC()
			rows = append(rows, row)
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	if bucketSeconds == seconds {
		return rows, nil
	}
	return aggregateRows(rows, bucketSeconds), nil
}

func statsBucketName(g models.StatsGranularity) ([]byte, bool) {
	switch g {
	case models.StatsGranularityTenSecond:
		return statsTenSecondBucket, true
	case models.StatsGranularityMinute:
		return statsMinuteBucket, true
	case models.StatsGranularityHour:
		return statsHourBucket, true
	case models.StatsGranularityDay:
		return statsDayBucket, true
	default:
		return nil, false
	}
}

// aggregateRows merges source rows into wider buckets.
func aggregateRows(rows []models.StatsBucketRow, bucketSeconds int64) []models.StatsBucketRow {
	out := make([]models.StatsBucketRow, 0, len(rows))
	index := make(map[int64]int, len(rows))
	for _, row := range rows {
		key := row.Time.Unix() / bucketSeconds
		pos, ok := index[key]
		if !ok {
			out = append(out, models.StatsBucketRow{Time: time.Unix(key*bucketSeconds, 0).UTC()})
			pos = len(out) - 1
			index[key] = pos
		}
		mergeBucketRow(&out[pos], row)
	}
	return out
}

func mergeBucketRow(dst *models.StatsBucketRow, src models.StatsBucketRow) {
	dst.BytesIn += src.BytesIn
	dst.BytesOut += src.BytesOut
	dst.Conns += src.Conns
	if src.ActiveConns > dst.ActiveConns {
		dst.ActiveConns = src.ActiveConns
	}
	if len(src.Rules) == 0 {
		return
	}
	byID := make(map[string]int, len(dst.Rules)+len(src.Rules))
	for i := range dst.Rules {
		byID[dst.Rules[i].ID] = i
	}
	for _, delta := range src.Rules {
		if i, ok := byID[delta.ID]; ok {
			merged := &dst.Rules[i]
			merged.BytesIn += delta.BytesIn
			merged.BytesOut += delta.BytesOut
			merged.Conns += delta.Conns
			if delta.ActiveConns > merged.ActiveConns {
				merged.ActiveConns = delta.ActiveConns
			}
			if merged.Name == "" {
				merged.Name = delta.Name
			}
			continue
		}
		byID[delta.ID] = len(dst.Rules)
		dst.Rules = append(dst.Rules, delta)
	}
}

// LoadTotals returns all-time global and per-rule counters.
func (s *boltStore) LoadTotals() (models.StatsTotalsSnapshot, error) {
	snapshot := models.StatsTotalsSnapshot{Rules: make(map[string]models.StatsTotals)}
	err := s.db.View(func(tx *bolt.Tx) error {
		return tx.Bucket(statsTotalsBucket).ForEach(func(k, v []byte) error {
			var totals models.StatsTotals
			if err := json.Unmarshal(v, &totals); err != nil {
				return err
			}
			if string(k) == globalStatsKey {
				snapshot.Global = totals
			} else {
				snapshot.Rules[string(k)] = totals
			}
			return nil
		})
	})
	return snapshot, err
}

// DeleteRuleStats removes the all-time counters for a deleted rule. Historical
// buckets are retained until their normal expiry so past reports stay consistent.
func (s *boltStore) DeleteRuleStats(ruleID string) error {
	if ruleID == "" || ruleID == globalStatsKey {
		return nil
	}
	s.statsMu.Lock()
	defer s.statsMu.Unlock()
	return s.db.Update(func(tx *bolt.Tx) error {
		return tx.Bucket(statsTotalsBucket).Delete([]byte(ruleID))
	})
}

// Backup writes a consistent snapshot of the bbolt database to w.
func (s *boltStore) Backup(w io.Writer) error {
	return s.db.View(func(tx *bolt.Tx) error {
		_, err := tx.WriteTo(w)
		return err
	})
}

func (s *boltStore) Close() error { return s.db.Close() }
