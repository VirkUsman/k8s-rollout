package probes_test

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/usmanvirk/k8s-rollout/internal/lifecycle"
	"github.com/usmanvirk/k8s-rollout/internal/probes"
)

func benchProbe(b *testing.B, path string, checks int) {
	l := lifecycle.New(lifecycle.DefaultTimings())
	l.Ready()
	for i := 0; i < checks; i++ {
		l.AddCheck(string(rune('a'+i)), func(context.Context) error { return nil })
	}
	mux := probes.Handler(l)
	req := httptest.NewRequest(http.MethodGet, path, nil)
	b.ReportAllocs()
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			w := httptest.NewRecorder()
			mux.ServeHTTP(w, req)
		}
	})
}

func BenchmarkHealthz(b *testing.B)          { benchProbe(b, "/healthz", 0) }
func BenchmarkReadyzNoChecks(b *testing.B)   { benchProbe(b, "/readyz", 0) }
func BenchmarkReadyzFiveChecks(b *testing.B) { benchProbe(b, "/readyz", 5) }
func BenchmarkStartupz(b *testing.B)         { benchProbe(b, "/startupz", 0) }
