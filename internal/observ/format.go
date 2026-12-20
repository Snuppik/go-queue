package observ

import (
	"fmt"
	"strings"
	"text/tabwriter"
	"time"

	"github.com/Snuppik/go-queue/internal/job"
)

// FormatJobPretty возвращает человекочитаемое представление задачи.
func FormatJobPretty(j job.Job) string {
	var sb strings.Builder

	sb.WriteString(formatKeyValue("ID", j.ID))
	sb.WriteString(formatKeyValue("Type", j.Type))
	sb.WriteString(formatKeyValue("Status", formatStatus(j.Status)))
	sb.WriteString(formatKeyValue("Attempts", fmt.Sprintf("%d", j.Attempts)))

	if len(j.Payload) > 0 {
		payload := strings.TrimSpace(string(j.Payload))
		if payload != "{}" {
			sb.WriteString(formatKeyValue("Payload", payload))
		}
	}

	if !j.NextRun.IsZero() {
		sb.WriteString(formatKeyValue("Next Run", formatTime(j.NextRun)))
	}
	if !j.Created.IsZero() {
		sb.WriteString(formatKeyValue("Created", formatTime(j.Created)))
	}
	if !j.Updated.IsZero() {
		sb.WriteString(formatKeyValue("Updated", formatTime(j.Updated)))
	}

	return sb.String()
}

// FormatJobsTable возвращает таблицу задач.
func FormatJobsTable(jobs []job.Job) string {
	if len(jobs) == 0 {
		return "No jobs found.\n"
	}

	var sb strings.Builder
	w := tabwriter.NewWriter(&sb, 0, 0, 2, ' ', 0)

	// Header
	fmt.Fprintln(w, "ID\tTYPE\tSTATUS\tATTEMPTS\tCREATED")
	fmt.Fprintln(w, "--\t----\t------\t--------\t-------")

	for _, j := range jobs {
		id := j.ID
		if len(id) > 8 {
			id = id[:8] + "..."
		}
		created := formatTimeShort(j.Created)
		fmt.Fprintf(w, "%s\t%s\t%s\t%d\t%s\n",
			id,
			j.Type,
			formatStatus(j.Status),
			j.Attempts,
			created,
		)
	}
	w.Flush()

	sb.WriteString(fmt.Sprintf("\nTotal: %d job(s)\n", len(jobs)))
	return sb.String()
}

// FormatMetricsPretty возвращает человекочитаемое представление метрик.
func FormatMetricsPretty(metrics map[string]float64) string {
	var sb strings.Builder

	sb.WriteString("📊 go-queue metrics\n")
	sb.WriteString(strings.Repeat("─", 40) + "\n")

	// Accepted & Completed
	if v, ok := metrics["accepted_total"]; ok {
		sb.WriteString(formatMetricLine("Jobs accepted", v))
	}
	if v, ok := metrics["completed_done"]; ok {
		sb.WriteString(formatMetricLine("Jobs completed", v))
	}
	if v, ok := metrics["completed_failed"]; ok && v > 0 {
		sb.WriteString(formatMetricLine("Jobs failed", v))
	}
	if v, ok := metrics["completed_retry"]; ok && v > 0 {
		sb.WriteString(formatMetricLine("Jobs retried", v))
	}
	if v, ok := metrics["completed_deferred"]; ok && v > 0 {
		sb.WriteString(formatMetricLine("Jobs deferred", v))
	}

	// Queue & Workers
	if v, ok := metrics["queue_depth"]; ok {
		sb.WriteString(formatMetricLine("Queue depth", v))
	}
	if v, ok := metrics["workers_active"]; ok {
		sb.WriteString(formatMetricLine("Active workers", v))
	}

	// Breaker
	if v, ok := metrics["breaker_state"]; ok {
		state := "closed"
		switch int(v) {
		case 1:
			state = "half-open"
		case 2:
			state = "open"
		}
		sb.WriteString(formatMetricLine("Circuit breaker", fmt.Sprintf("%s", state)))
	}

	// Rate limited
	if v, ok := metrics["rate_limited_total"]; ok && v > 0 {
		sb.WriteString(formatMetricLine("Rate limited", v))
	}

	return sb.String()
}

func formatKeyValue(key, value string) string {
	return fmt.Sprintf("  %-12s %s\n", key+":", value)
}

func formatMetricLine(name string, value any) string {
	return fmt.Sprintf("  %-20s %v\n", name+":", value)
}

func formatStatus(s job.Status) string {
	switch s {
	case job.StatusQueued:
		return "⏳ queued"
	case job.StatusRunning:
		return "🔄 running"
	case job.StatusDone:
		return "✅ done"
	case job.StatusFailed:
		return "❌ failed"
	default:
		return string(s)
	}
}

func formatTime(t time.Time) string {
	if t.IsZero() {
		return "-"
	}
	return t.Format("2006-01-02 15:04:05")
}

func formatTimeShort(t time.Time) string {
	if t.IsZero() {
		return "-"
	}
	return t.Format("15:04:05")
}
