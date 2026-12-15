package benchmarks

import (
	"context"
	"testing"
	"time"

	yu "github.com/Okysu/Yu"
)

// Measure only DAG execution, without a server, sockets or JSON serialization.
func BenchmarkYuSingleRequest(b *testing.B) {
	skill := func(req yu.Request) yu.Response { return yu.Response{Status: 204} }
	dag := yu.CompileDAG("GET-/single", nil, skill)
	for _, name := range []string{"direct", "deadline"} {
		b.Run(name, func(b *testing.B) {
			ctx := context.Background()
			if name == "deadline" {
				var cancel context.CancelFunc
				ctx, cancel = context.WithTimeout(ctx, time.Hour)
				defer cancel()
			}
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				if r, err := dag.Run(ctx, nil, yu.Request{}); err != nil || r.Status != 204 {
					b.Fatalf("got %v, %v", r, err)
				}
			}
		})
	}
}

// BenchmarkYuTimedChain measures a request that crosses several serial skills.
func BenchmarkYuTimedChain(b *testing.B) {
	type user int
	type profile int
	type summary int
	dag := yu.CompileDAG("GET-/summary", nil,
		func(yu.Request) user { return 1 },
		func(u user) profile { return profile(u) + 1 },
		func(p profile) summary { return summary(p) + 1 },
		func(s summary) yu.Response { return yu.Response{Status: 200 + int(s)} },
	)
	ctx, cancel := context.WithTimeout(context.Background(), time.Hour)
	defer cancel()
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if r, err := dag.Run(ctx, nil, yu.Request{}); err != nil || r.Status != 203 {
			b.Fatalf("got %v, %v", r, err)
		}
	}
}
