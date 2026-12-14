package web

import (
	"bytes"
	"encoding/csv"
	"fmt"
	"net/http"
	"sort"
	"strconv"
	"time"

	"go-port-forward/internal/models"
	"go-port-forward/pkg/serializer/json"
)

func (h *handler) statsHistory(w http.ResponseWriter, r *http.Request) {
	window, err := models.ParseStatsRange(r.URL.Query().Get("range"))
	if err != nil {
		fail(w, http.StatusBadRequest, err.Error())
		return
	}
	data, err := h.buildStatsHistory(window, r.URL.Query().Get("rule_id"))
	if err != nil {
		fail(w, http.StatusInternalServerError, err.Error())
		return
	}
	ok(w, data)
}

func (h *handler) buildStatsHistory(window models.StatsRangeWindow, ruleID string) (*models.StatsHistoryResponse, error) {
	bucketSecs := window.BucketSeconds
	to := time.Now()
	from := to.Add(-window.Duration).Truncate(time.Duration(bucketSecs) * time.Second)

	rows, err := h.mgr.QueryStats(from, to, window.Granularity, bucketSecs)
	if err != nil {
		return nil, err
	}
	currentRules, err := h.mgr.ListRules()
	if err != nil {
		return nil, err
	}
	known := make(map[string]bool, len(currentRules))
	activeByID := make(map[string]int64, len(currentRules))
	ruleName := ""
	for _, rule := range currentRules {
		known[rule.ID] = true
		activeByID[rule.ID] = rule.ActiveConns
		if rule.ID == ruleID {
			ruleName = rule.Name
		}
	}

	summary := models.StatsSummary{}
	rulesAgg := make(map[string]*models.RuleStatsSummary)
	seconds := float64(bucketSecs)
	filteredRows := make([]models.StatsBucketRow, 0, len(rows))
	for i := range rows {
		row := rows[i]
		if ruleID != "" {
			var matched *models.RuleStatsDelta
			for j := range row.Rules {
				if row.Rules[j].ID == ruleID {
					matched = &row.Rules[j]
					break
				}
			}
			if matched == nil {
				continue
			}
			if ruleName == "" {
				ruleName = matched.Name
			}
			row.BytesIn = matched.BytesIn
			row.BytesOut = matched.BytesOut
			row.Conns = matched.Conns
			row.ActiveConns = matched.ActiveConns
			row.Rules = []models.RuleStatsDelta{*matched}
		} else {
			filtered := row.Rules[:0]
			for _, delta := range row.Rules {
				if known[delta.ID] {
					filtered = append(filtered, delta)
				}
			}
			row.Rules = filtered
		}
		filteredRows = append(filteredRows, row)

		summary.BytesIn += row.BytesIn
		summary.BytesOut += row.BytesOut
		summary.Conns += row.Conns
		if float64(row.BytesIn)/seconds > summary.PeakBytesInRate {
			summary.PeakBytesInRate = float64(row.BytesIn) / seconds
		}
		if float64(row.BytesOut)/seconds > summary.PeakBytesOutRate {
			summary.PeakBytesOutRate = float64(row.BytesOut) / seconds
		}
		if row.ActiveConns > summary.ActiveConns {
			summary.ActiveConns = row.ActiveConns
		}
		for _, delta := range row.Rules {
			agg := rulesAgg[delta.ID]
			if agg == nil {
				agg = &models.RuleStatsSummary{ID: delta.ID, Name: delta.Name}
				rulesAgg[delta.ID] = agg
			} else if agg.Name == "" {
				agg.Name = delta.Name
			}
			agg.BytesIn += delta.BytesIn
			agg.BytesOut += delta.BytesOut
			agg.Conns += delta.Conns
			agg.ActiveConns = activeByID[delta.ID]
			if delta.ActiveConns > agg.ActiveConns {
				agg.ActiveConns = delta.ActiveConns
			}
		}
	}
	summary.TotalBytes = summary.BytesIn + summary.BytesOut

	ranked := make([]models.RuleStatsSummary, 0, len(rulesAgg))
	for id, agg := range rulesAgg {
		agg.TotalBytes = agg.BytesIn + agg.BytesOut
		agg.ActiveConns = activeByID[id]
		ranked = append(ranked, *agg)
	}
	sort.Slice(ranked, func(i, j int) bool {
		if ranked[i].TotalBytes != ranked[j].TotalBytes {
			return ranked[i].TotalBytes > ranked[j].TotalBytes
		}
		if ranked[i].Conns != ranked[j].Conns {
			return ranked[i].Conns > ranked[j].Conns
		}
		return ranked[i].Name < ranked[j].Name
	})
	if ruleID == "" && len(ranked) > 20 {
		ranked = ranked[:20]
	}

	cumulative := h.mgr.StatsTotalsSnapshot().Global
	if ruleID != "" {
		if totals, exists := h.mgr.StatsTotalsSnapshot().Rules[ruleID]; exists {
			cumulative = totals
		}
	}
	return &models.StatsHistoryResponse{
		Range:       window.Range,
		Granularity: window.Granularity,
		RuleID:      ruleID,
		RuleName:    ruleName,
		From:        from,
		To:          to,
		BucketSecs:  bucketSecs,
		Summary:     summary,
		Series:      filteredRows,
		Rules:       ranked,
		Cumulative:  cumulative,
	}, nil
}

func (h *handler) statsExport(w http.ResponseWriter, r *http.Request) {
	window, err := models.ParseStatsRange(r.URL.Query().Get("range"))
	if err != nil {
		fail(w, http.StatusBadRequest, err.Error())
		return
	}
	data, err := h.buildStatsHistory(window, r.URL.Query().Get("rule_id"))
	if err != nil {
		fail(w, http.StatusInternalServerError, err.Error())
		return
	}
	exportType := r.URL.Query().Get("type")
	if exportType == "" {
		exportType = "series"
	}
	filename := fmt.Sprintf("stats-%s-%s.csv", window.Range, time.Now().Format("20060102-150405"))
	w.Header().Set("Content-Type", "text/csv; charset=utf-8")
	w.Header().Set("Content-Disposition", fmt.Sprintf("attachment; filename=%q", filename))
	_, _ = w.Write([]byte("\xEF\xBB\xBF"))

	cw := csv.NewWriter(w)
	defer cw.Flush()
	switch exportType {
	case "rules":
		_ = cw.Write([]string{"id", "name", "bytes_in", "bytes_out", "total_bytes", "total_conns", "active_conns"})
		for _, rule := range data.Rules {
			_ = cw.Write([]string{
				rule.ID, rule.Name,
				strconv.FormatInt(rule.BytesIn, 10), strconv.FormatInt(rule.BytesOut, 10),
				strconv.FormatInt(rule.TotalBytes, 10), strconv.FormatInt(rule.Conns, 10),
				strconv.FormatInt(rule.ActiveConns, 10),
			})
		}
	case "series":
		_ = cw.Write([]string{"time", "bytes_in", "bytes_out", "conns", "active_conns"})
		for _, row := range data.Series {
			_ = cw.Write([]string{
				row.Time.Format(time.RFC3339), strconv.FormatInt(row.BytesIn, 10),
				strconv.FormatInt(row.BytesOut, 10), strconv.FormatInt(row.Conns, 10),
				strconv.FormatInt(row.ActiveConns, 10),
			})
		}
	default:
		fail(w, http.StatusBadRequest, "type must be series or rules")
	}
}

func (h *handler) statsStream(w http.ResponseWriter, r *http.Request) {
	flusher, ok := w.(http.Flusher)
	if !ok {
		fail(w, http.StatusInternalServerError, "streaming unsupported")
		return
	}
	w.Header().Set("Content-Type", "text/event-stream; charset=utf-8")
	w.Header().Set("Cache-Control", "no-store")
	w.Header().Set("Connection", "keep-alive")
	w.Header().Set("X-Accel-Buffering", "no")
	w.WriteHeader(http.StatusOK)
	_, _ = fmt.Fprint(w, "event: ready\ndata: {\"ok\":true}\n\n")
	flusher.Flush()

	ch, cancel := h.mgr.SubscribeStats(8)
	defer cancel()
	rc := http.NewResponseController(w)
	keepalive := time.NewTicker(15 * time.Second)
	defer keepalive.Stop()
	for {
		select {
		case <-r.Context().Done():
			return
		case sample, ok := <-ch:
			if !ok {
				return
			}
			_ = rc.SetWriteDeadline(time.Now().Add(10 * time.Second))
			data, err := json.Marshal(sample)
			if err != nil {
				continue
			}
			_, _ = fmt.Fprintf(w, "event: stats\ndata: %s\n\n", data)
			flusher.Flush()
		case <-keepalive.C:
			_ = rc.SetWriteDeadline(time.Now().Add(10 * time.Second))
			_, _ = fmt.Fprint(w, ": keepalive\n\n")
			flusher.Flush()
		}
	}
}

func (h *handler) alertsStatus(w http.ResponseWriter, _ *http.Request) {
	ok(w, h.mgr.AlertStatus())
}

// --- rule configuration export/import ---

type ruleExportEntry struct {
	Name        string          `json:"name"`
	ListenAddr  string          `json:"listen_addr"`
	Protocol    models.Protocol `json:"protocol"`
	TargetAddr  string          `json:"target_addr"`
	Comment     string          `json:"comment"`
	ListenPort  int             `json:"listen_port"`
	TargetPort  int             `json:"target_port"`
	Enabled     bool            `json:"enabled"`
	AddFirewall bool            `json:"add_firewall"`
}

type ruleExportPayload struct {
	Version    string            `json:"version"`
	ExportedAt time.Time         `json:"exported_at"`
	Rules      []ruleExportEntry `json:"rules"`
}

type ruleImportPayload struct {
	Version    string            `json:"version"`
	ExportedAt time.Time         `json:"exported_at"`
	Rules      []ruleExportEntry `json:"rules"`
}

type ruleImportResult struct {
	Errors   []string `json:"errors,omitempty"`
	Imported int      `json:"imported"`
	Skipped  int      `json:"skipped"`
}

func (h *handler) exportRules(w http.ResponseWriter, _ *http.Request) {
	rules, err := h.mgr.ListRules()
	if err != nil {
		fail(w, http.StatusInternalServerError, err.Error())
		return
	}
	payload := ruleExportPayload{Version: "1", ExportedAt: time.Now(), Rules: make([]ruleExportEntry, 0, len(rules))}
	for _, rule := range rules {
		payload.Rules = append(payload.Rules, ruleExportEntry{
			Name: rule.Name, ListenAddr: rule.ListenAddr, Protocol: rule.Protocol,
			TargetAddr: rule.TargetAddr, Comment: rule.Comment, ListenPort: rule.ListenPort,
			TargetPort: rule.TargetPort, Enabled: rule.Enabled, AddFirewall: rule.AddFirewall,
		})
	}
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.Header().Set("Content-Disposition", fmt.Sprintf("attachment; filename=%q", "port-forward-rules-"+time.Now().Format("20060102-150405")+".json"))
	_ = json.NewEncoder(w).Encode(payload)
}

func (h *handler) importRules(w http.ResponseWriter, r *http.Request) {
	var payload ruleImportPayload
	if err := decodeBody(w, r, &payload); err != nil {
		fail(w, http.StatusBadRequest, err.Error())
		return
	}
	result := ruleImportResult{}
	for _, entry := range payload.Rules {
		req := &models.CreateRuleRequest{
			Name: entry.Name, ListenAddr: entry.ListenAddr, Protocol: entry.Protocol,
			TargetAddr: entry.TargetAddr, Comment: entry.Comment, ListenPort: entry.ListenPort,
			TargetPort: entry.TargetPort, Enabled: entry.Enabled, AddFirewall: entry.AddFirewall,
		}
		if err := models.ValidateCreateRuleRequest(req); err != nil {
			result.Skipped++
			if len(result.Errors) < 10 {
				result.Errors = append(result.Errors, entry.Name+": "+err.Error())
			}
			continue
		}
		if _, err := h.mgr.AddRule(req); err != nil {
			result.Skipped++
			if len(result.Errors) < 10 {
				result.Errors = append(result.Errors, entry.Name+": "+err.Error())
			}
			continue
		}
		result.Imported++
	}
	ok(w, result)
}

func (h *handler) backupDB(w http.ResponseWriter, _ *http.Request) {
	var buf bytes.Buffer
	if err := h.mgr.BackupDB(&buf); err != nil {
		fail(w, http.StatusInternalServerError, err.Error())
		return
	}
	w.Header().Set("Content-Type", "application/octet-stream")
	w.Header().Set("Content-Disposition", fmt.Sprintf("attachment; filename=%q", "rules-"+time.Now().Format("20060102-150405")+".db"))
	_, _ = w.Write(buf.Bytes())
}
