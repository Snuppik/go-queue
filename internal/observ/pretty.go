package observ

import (
	"fmt"
	"net/http"
	"strings"
)

// PrettyHandler возвращает HTTP handler для pretty-вывода метрик.
// По умолчанию отдаёт текстовый формат, при Accept: application/json — JSON.
func PrettyHandler(m *Metrics) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		accept := r.Header.Get("Accept")

		// Если явно запрошен JSON — отдаём Prometheus формат
		if strings.Contains(accept, "application/json") {
			m.Handler().ServeHTTP(w, r)
			return
		}

		// По умолчанию — pretty текст
		w.Header().Set("Content-Type", "text/plain; charset=utf-8")
		w.WriteHeader(http.StatusOK)

		var sb strings.Builder
		sb.WriteString("📊 go-queue metrics\n")
		sb.WriteString(strings.Repeat("─", 50))
		sb.WriteString("\n\n")

		writePrettyMetrics(&sb, m)
		_, _ = w.Write([]byte(sb.String()))
	})
}


func writePrettyMetrics(sb *strings.Builder, m *Metrics) {
	// Собираем метрики из registry
	metrics := collectMetrics(m)

	// Основная информация
	sb.WriteString(formatMetric("Accepted jobs", metrics["accepted_total"]))
	sb.WriteString(formatMetric("Completed jobs", metrics["completed_done"]))
	if metrics["completed_failed"] > 0 {
		sb.WriteString(formatMetric("Failed jobs", metrics["completed_failed"]))
	}
	if metrics["completed_retry"] > 0 {
		sb.WriteString(formatMetric("Retried jobs", metrics["completed_retry"]))
	}
	if metrics["completed_deferred"] > 0 {
		sb.WriteString(formatMetric("Deferred jobs", metrics["completed_deferred"]))
	}

	sb.WriteString("\n")

	// Очередь и воркеры
	sb.WriteString(formatMetric("Queue depth", metrics["queue_depth"]))
	sb.WriteString(formatMetric("Active workers", metrics["workers_active"]))

	// Circuit breaker
	breakerState := "closed"
	switch int(metrics["breaker_state"]) {
	case 1:
		breakerState = "half-open"
	case 2:
		breakerState = "open"
	}
	sb.WriteString(formatMetric("Circuit breaker", breakerState))

	// Rate limiting
	if metrics["rate_limited_total"] > 0 {
		sb.WriteString(formatMetric("Rate limited", metrics["rate_limited_total"]))
	}

	// Длительность
	if metrics["duration_count"] > 0 {
		avg := metrics["duration_sum"] / metrics["duration_count"]
		sb.WriteString(formatMetric("Avg duration", fmt.Sprintf("%.3fs", avg)))
		sb.WriteString(formatMetric("Total jobs", metrics["duration_count"]))
	}
}

func formatMetric(name string, value any) string {
	return fmt.Sprintf("  %-20s %v\n", name+":", value)
}