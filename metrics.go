package yu

import (
	"sync"
	"time"
)

// Stats summarizes completed calls since registration. ErrorRate is in [0,1].
// Durations are in nanoseconds when encoded as JSON.
type Stats struct {
	Calls         uint64        `json:"calls"`
	Errors        uint64        `json:"errors"`
	ErrorRate     float64       `json:"error_rate"`
	TotalDuration time.Duration `json:"total_duration_ns"`
	MeanDuration  time.Duration `json:"mean_duration_ns"`
	MaxDuration   time.Duration `json:"max_duration_ns"`
}

// NodeStats identifies a skill by its registration index and short name.
type NodeStats struct {
	Index int    `json:"index"`
	Name  string `json:"name"`
	Stats
}

// RouteStats includes node calls and, for partitioned routes, lane pressure.
type RouteStats struct {
	Stats
	Nodes []NodeStats `json:"nodes"`
	Lanes []LaneStats `json:"lanes,omitempty"`
}

type metric struct {
	mu    sync.Mutex
	stats Stats
}

func (m *metric) observe(start time.Time, failed bool) {
	d := time.Since(start)
	m.mu.Lock()
	m.stats.Calls++
	if failed {
		m.stats.Errors++
	}
	m.stats.TotalDuration += d
	m.stats.MaxDuration = max(m.stats.MaxDuration, d)
	m.mu.Unlock()
}

func (m *metric) snapshot() Stats {
	m.mu.Lock()
	s := m.stats
	m.mu.Unlock()
	if s.Calls > 0 {
		s.ErrorRate = float64(s.Errors) / float64(s.Calls)
		s.MeanDuration = s.TotalDuration / time.Duration(s.Calls)
	}
	return s
}

// Metrics returns independent snapshots keyed by method and registered pattern.
// EnableMetrics covers DAG routes. Raw handlers and internal routes are excluded.
func (engine *Engine) Metrics() map[string]RouteStats {
	result := make(map[string]RouteStats)
	for key, entry := range engine.router.entries {
		if entry.metric == nil || entry.internal {
			continue
		}
		s := RouteStats{Stats: entry.metric.snapshot(), Nodes: make([]NodeStats, len(entry.dag.Nodes))}
		for i, n := range entry.dag.Nodes {
			s.Nodes[i] = NodeStats{Index: i, Name: n.Name, Stats: n.metric.snapshot()}
		}
		if entry.scheduler != nil {
			s.Lanes = entry.scheduler.Stats()
		}
		result[key] = s
	}
	return result
}
