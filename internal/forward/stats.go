package forward

import (
	"io"
	"time"

	"go-port-forward/internal/logger"
	"go-port-forward/internal/models"
)

type statsCounters struct {
	bytesIn  int64
	bytesOut int64
	conns    int64
	active   int64
}

type statsRuleSnapshot struct {
	id    string
	name  string
	live  statsCounters
	delta statsCounters
}

func nonNegativeDelta(current, baseline int64) int64 {
	if current > baseline {
		return current - baseline
	}
	return 0
}

func (m *Manager) loadStats() error {
	snapshot, err := m.store.LoadTotals()
	if err != nil {
		return err
	}
	m.statsTotals = snapshot
	m.statsBaselines = make(map[string]statsCounters)
	return nil
}

func (m *Manager) startStatsLoop() {
	interval := m.statsInterval
	if interval <= 0 {
		interval = defaultStatsSampleInterval
	}
	go func() {
		ticker := time.NewTicker(interval)
		defer ticker.Stop()
		for {
			select {
			case <-ticker.C:
				m.sampleStats()
			case <-m.statsStop:
				return
			}
		}
	}()
}

func (m *Manager) stopStatsLoop() {
	m.statsStopOnce.Do(func() { close(m.statsStop) })
}

// flushStats writes the final pending delta during shutdown.
func (m *Manager) flushStats() {
	m.sampleStats()
}

// sampleStats computes live deltas, persists them, and only advances the
// in-memory baseline after a successful write so failures are retried.
func (m *Manager) sampleStats() {
	m.statsSampleMu.Lock()
	defer m.statsSampleMu.Unlock()

	m.mu.RLock()
	m.statsMu.Lock()
	now := time.Now()
	sample := models.StatsSample{Time: now, Rules: make([]models.RuleStatsDelta, 0, len(m.rules))}
	snapshots := make([]statsRuleSnapshot, 0, len(m.rules))
	for _, r := range m.rules {
		live := statsCounters{}
		if e, ok := m.active[r.ID]; ok {
			live.bytesIn, live.bytesOut, live.active, live.conns = mergeStats(e)
		}
		base := m.statsBaselines[r.ID]
		delta := statsCounters{
			bytesIn:  nonNegativeDelta(live.bytesIn, base.bytesIn),
			bytesOut: nonNegativeDelta(live.bytesOut, base.bytesOut),
			conns:    nonNegativeDelta(live.conns, base.conns),
			active:   live.active,
		}
		snapshots = append(snapshots, statsRuleSnapshot{id: r.ID, name: r.Name, live: live, delta: delta})

		sample.BytesIn += delta.bytesIn
		sample.BytesOut += delta.bytesOut
		sample.Conns += delta.conns
		sample.ActiveConns += live.active
		sample.Rules = append(sample.Rules, models.RuleStatsDelta{
			ID:          r.ID,
			Name:        r.Name,
			BytesIn:     delta.bytesIn,
			BytesOut:    delta.bytesOut,
			Conns:       delta.conns,
			ActiveConns: live.active,
		})
	}
	m.statsMu.Unlock()
	m.mu.RUnlock()

	if err := m.store.RecordStats(sample); err != nil {
		m.statsWriteFailures.Add(1)
		logger.S.Warnw("failed to persist traffic stats, will retry", "err", err)
		return
	}
	m.statsLastSampleAt.Store(now.UnixNano())

	m.mu.RLock()
	m.statsMu.Lock()
	global := m.statsTotals.Global
	for _, snap := range snapshots {
		if _, ok := m.rules[snap.id]; !ok {
			continue
		}
		totals := m.statsTotals.Rules[snap.id]
		totals.BytesIn += snap.delta.bytesIn
		totals.BytesOut += snap.delta.bytesOut
		totals.Conns += snap.delta.conns
		m.statsTotals.Rules[snap.id] = totals
		m.statsBaselines[snap.id] = snap.live
	}
	global.BytesIn += sample.BytesIn
	global.BytesOut += sample.BytesOut
	global.Conns += sample.Conns
	m.statsTotals.Global = global
	m.statsMu.Unlock()
	m.mu.RUnlock()

	m.broadcastStats(sample)
}

func (m *Manager) broadcastStats(sample models.StatsSample) {
	m.statsSubMu.Lock()
	defer m.statsSubMu.Unlock()
	for ch := range m.statsSubs {
		select {
		case ch <- sample:
		default:
			m.statsSubDrops.Add(1)
		}
	}
}

// SubscribeStats returns a buffered stream of samples and an unsubscribe func.
func (m *Manager) SubscribeStats(buffer int) (<-chan models.StatsSample, func()) {
	if buffer <= 0 {
		buffer = 8
	}
	ch := make(chan models.StatsSample, buffer)
	m.statsSubMu.Lock()
	m.statsSubs[ch] = struct{}{}
	m.statsSubMu.Unlock()
	return ch, func() {
		m.statsSubMu.Lock()
		delete(m.statsSubs, ch)
		m.statsSubMu.Unlock()
	}
}

// resetStatsBaselineLocked is called when a forwarder is started or stopped,
// because a fresh forwarder restarts its counters at zero.
func (m *Manager) resetStatsBaselineLocked(id string) {
	m.statsMu.Lock()
	m.statsBaselines[id] = statsCounters{}
	m.statsMu.Unlock()
}

// StatsTotalsSnapshot returns a copy of all-time counters for the stats API.
func (m *Manager) StatsTotalsSnapshot() models.StatsTotalsSnapshot {
	m.statsMu.Lock()
	defer m.statsMu.Unlock()
	snapshot := models.StatsTotalsSnapshot{
		Global: m.statsTotals.Global,
		Rules:  make(map[string]models.StatsTotals, len(m.statsTotals.Rules)),
	}
	for id, totals := range m.statsTotals.Rules {
		snapshot.Rules[id] = totals
	}
	return snapshot
}

// QueryStats exposes stored history to the web layer.
func (m *Manager) QueryStats(from, to time.Time, granularity models.StatsGranularity, bucketSeconds int64) ([]models.StatsBucketRow, error) {
	return m.store.QueryStats(from, to, granularity, bucketSeconds)
}

// BackupDB streams a consistent database snapshot.
func (m *Manager) BackupDB(w io.Writer) error {
	return m.store.Backup(w)
}

func (m *Manager) StatsWriteFailures() int64 { return m.statsWriteFailures.Load() }

func (m *Manager) StatsSubscriberDrops() int64 { return m.statsSubDrops.Load() }

func (m *Manager) StatsSampleInterval() time.Duration {
	if m.statsInterval <= 0 {
		return defaultStatsSampleInterval
	}
	return m.statsInterval
}

func (m *Manager) StatsLastSampleAt() time.Time {
	ns := m.statsLastSampleAt.Load()
	if ns == 0 {
		return time.Time{}
	}
	return time.Unix(0, ns)
}
