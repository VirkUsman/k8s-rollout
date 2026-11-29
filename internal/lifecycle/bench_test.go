package lifecycle_test

import (
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/usmanvirk/k8s-rollout/internal/lifecycle"
)

type nopWriter struct{ h http.Header }

func (n nopWriter) Header() http.Header       { return n.h }
func (nopWriter) Write(p []byte) (int, error) { return len(p), nil }
func (nopWriter) WriteHeader(int)             {}

func benchHandler(b *testing.B, h http.Handler) {
	req := httptest.NewRequest(http.MethodGet, "/", nil)
	w := nopWriter{h: http.Header{}}
	b.ReportAllocs()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			h.ServeHTTP(w, req)
		}
	})
}

var empty = http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { w.Write([]byte("ok")) })

func BenchmarkBareHandler(b *testing.B) { benchHandler(b, empty) }

func BenchmarkTrackedHandler(b *testing.B) {
	l := lifecycle.New(lifecycle.DefaultTimings())
	l.Ready()
	benchHandler(b, lifecycle.Track(l, empty))
}
