package forward

import (
	"bytes"
	"encoding/json"
	"fmt"
	"net/http"
	"time"

	"go-port-forward/internal/logger"
	"go-port-forward/internal/models"
)

type alertPayload struct {
	Type      string    `json:"type"`
	Message   string    `json:"message"`
	Value     float64   `json:"value"`
	Threshold float64   `json:"threshold"`
	Time      time.Time `json:"time"`
}

func (m *Manager) startAlertLoop() {
	if !m.alertOptions.Enabled || m.alertOptions.WebhookURL == "" {
		return
	}
	interval := m.alertOptions.Interval
	if interval <= 0 {
		interval = 30 * time.Second
	}
	go func() {
		ticker := time.NewTicker(interval)
		defer ticker.Stop()
		for {
			select {
			case <-ticker.C:
				m.evaluateAlerts()
			case <-m.alertStop:
				return
			}
		}
	}()
}

func (m *Manager) stopAlertLoop() {
	m.alertStopOnce.Do(func() { close(m.alertStop) })
}

func (m *Manager) evaluateAlerts() {
	now := time.Now()
	rules, err := m.ListRules()
	if err != nil {
		return
	}
	errorRules := 0
	active := int64(0)
	for _, rule := range rules {
		if rule.Status == models.StatusError {
			errorRules++
		}
		active += rule.ActiveConns
	}

	totals := m.StatsTotalsSnapshot().Global
	m.alertMu.Lock()
	var rateMB float64
	if !m.alertLastAtTime.IsZero() {
		elapsed := now.Sub(m.alertLastAtTime).Seconds()
		delta := (totals.BytesIn - m.alertLastTotals.BytesIn) + (totals.BytesOut - m.alertLastTotals.BytesOut)
		if elapsed > 0 && delta > 0 {
			rateMB = float64(delta) / 1024 / 1024 / elapsed
		}
	}
	m.alertLastAtTime = now
	m.alertLastTotals = totals
	m.alertMu.Unlock()

	checks := []struct {
		kind      string
		value     float64
		threshold int
		message   string
	}{
		{"error_rules", float64(errorRules), m.alertOptions.ErrorRulesThreshold,
			fmt.Sprintf("错误规则数 %d 超过阈值 %d", errorRules, m.alertOptions.ErrorRulesThreshold)},
		{"active_connections", float64(active), m.alertOptions.ActiveConnectionsThreshold,
			fmt.Sprintf("活跃连接数 %d 超过阈值 %d", active, m.alertOptions.ActiveConnectionsThreshold)},
		{"traffic_rate_mb", rateMB, m.alertOptions.TrafficRateMBThreshold,
			fmt.Sprintf("流量速率 %.2f MB/s 超过阈值 %d MB/s", rateMB, m.alertOptions.TrafficRateMBThreshold)},
	}
	for _, check := range checks {
		if check.threshold <= 0 || check.value < float64(check.threshold) {
			continue
		}
		if !m.alertCooldownReady(check.kind, now) {
			continue
		}
		m.sendAlert(alertPayload{
			Type:      check.kind,
			Message:   check.message,
			Value:     check.value,
			Threshold: float64(check.threshold),
			Time:      now,
		})
	}
}

func (m *Manager) alertCooldownReady(kind string, now time.Time) bool {
	m.alertMu.Lock()
	defer m.alertMu.Unlock()
	if last, ok := m.alertLastAt[kind]; ok && now.Sub(last) < m.alertOptions.Cooldown {
		return false
	}
	m.alertLastAt[kind] = now
	return true
}

func (m *Manager) sendAlert(payload alertPayload) {
	data, err := json.Marshal(payload)
	if err != nil {
		logger.S.Warnw("failed to encode alert payload", "err", err)
		return
	}
	client := &http.Client{Timeout: 5 * time.Second}
	resp, err := client.Post(m.alertOptions.WebhookURL, "application/json", bytes.NewReader(data))
	if err != nil {
		logger.S.Warnw("alert webhook request failed", "type", payload.Type, "err", err)
		return
	}
	defer resp.Body.Close()
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		logger.S.Warnw("alert webhook returned non-2xx", "type", payload.Type, "status", resp.StatusCode)
		return
	}
	logger.S.Infow("alert webhook delivered", "type", payload.Type, "value", payload.Value)
}

// AlertStatus returns the current alert configuration and last-fired times.
func (m *Manager) AlertStatus() models.AlertStatus {
	m.alertMu.Lock()
	defer m.alertMu.Unlock()
	last := make(map[string]time.Time, len(m.alertLastAt))
	for kind, at := range m.alertLastAt {
		last[kind] = at
	}
	return models.AlertStatus{
		Enabled:                    m.alertOptions.Enabled,
		WebhookConfigured:          m.alertOptions.WebhookURL != "",
		IntervalSeconds:            int(m.alertOptions.Interval / time.Second),
		CooldownSeconds:            int(m.alertOptions.Cooldown / time.Second),
		ErrorRulesThreshold:        m.alertOptions.ErrorRulesThreshold,
		ActiveConnectionsThreshold: m.alertOptions.ActiveConnectionsThreshold,
		TrafficRateMBThreshold:     m.alertOptions.TrafficRateMBThreshold,
		LastFired:                  last,
	}
}
