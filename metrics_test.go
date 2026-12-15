package yu

import (
	"encoding/json"
	"strings"
	"testing"
	"time"
)

func TestLatencyPercentiles(t *testing.T) {
	var m metric
	if got := m.snapshot(); got != (Stats{}) {
		t.Fatalf("empty stats: %+v", got)
	}
	for i := 100; i > 0; i-- {
		m.record(time.Duration(i), i > 90)
	}
	s := m.snapshot()
	if s.P95Duration != 95 || s.P99Duration != 99 || s.MaxDuration != 100 || s.Errors != 10 {
		t.Fatalf("nearest ranks: %+v", s)
	}
	b, err := json.Marshal(s)
	if err != nil || !strings.Contains(string(b), `"p95_duration_ns":95`) || !strings.Contains(string(b), `"p99_duration_ns":99`) {
		t.Fatalf("duration JSON: %s (%v)", b, err)
	}
}

func TestLatencyWindowEviction(t *testing.T) {
	var m metric
	for range latencyWindow {
		m.record(time.Hour, true)
	}
	for i := 1; i <= latencyWindow; i++ {
		m.record(time.Duration(i), false)
	}
	s := m.snapshot()
	if len(m.samples) != latencyWindow || s.P95Duration != 973 || s.P99Duration != 1014 ||
		s.Calls != 2048 || s.ErrorRate != 0.5 || s.MaxDuration != time.Hour {
		t.Fatalf("window and lifetime statistics: %+v", s)
	}
	m.record(time.Hour, false)
	if got := m.snapshot(); got.P95Duration != 974 || got.P99Duration != 1015 {
		t.Fatalf("an old sample was retained after wrapping: %+v", got)
	}
}
