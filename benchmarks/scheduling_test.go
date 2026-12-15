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
