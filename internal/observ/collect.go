package observ

// collectMetrics извлекает метрики из Prometheus registry.
func collectMetrics(m *Metrics) map[string]float64 {
	result := make(map[string]float64)

	// Инициализируем значения по умолчанию
	for _, key := range []string{
		"accepted_total", "completed_done", "completed_failed",
		"completed_retry", "completed_deferred", "queue_depth",
		"workers_active", "breaker_state", "rate_limited_total",
		"duration_sum", "duration_count",
	} {
		result[key] = 0
	}

	// Собираем метрики через registry.Gather()
	families, err := m.reg.Gather()
	if err != nil {
		return result
	}

	for _, family := range families {
		switch family.GetName() {
		case "goqueue_jobs_accepted_total":
			if len(family.GetMetric()) > 0 {
				result["accepted_total"] = family.GetMetric()[0].GetCounter().GetValue()
			}
		case "goqueue_requests_rate_limited_total":
			if len(family.GetMetric()) > 0 {
				result["rate_limited_total"] = family.GetMetric()[0].GetCounter().GetValue()
			}
		case "goqueue_jobs_completed_total":
			for _, metric := range family.GetMetric() {
				for _, label := range metric.GetLabel() {
					if label.GetName() == "result" {
						value := metric.GetCounter().GetValue()
						switch label.GetValue() {
						case "done":
							result["completed_done"] = value
						case "failed":
							result["completed_failed"] = value
						case "retry":
							result["completed_retry"] = value
						case "deferred":
							result["completed_deferred"] = value
						}
					}
				}
			}
		case "goqueue_job_duration_seconds":
			for _, metric := range family.GetMetric() {
				result["duration_sum"] = metric.GetHistogram().GetSampleSum()
				result["duration_count"] = float64(metric.GetHistogram().GetSampleCount())
			}
		}
	}

	return result
}