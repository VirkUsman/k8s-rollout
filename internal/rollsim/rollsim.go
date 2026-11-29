// Package rollsim replays one pod replacement against clients that learn
// about it late.
//
// Two backends run the real lifecycle code. At time zero the old one gets its
// SIGTERM. Each client stands for one kube-proxy or ingress, and stops sending
// to the old pod only when the endpoint removal reaches it, which happens at
// some moment between zero and Lag. Until then it keeps routing new
// connections to the old pod, exactly as the real thing does.
//
// What it can not do is tell you your cluster's Lag. That is a property of
// kube-proxy sync, ingress caches and node load, and it has to be measured
// where it happens. What it does show is what each Drain value does when the
// lag is a given size.
package rollsim

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"sync"
	"sync/atomic"
	"time"

	"github.com/usmanvirk/k8s-rollout/internal/lifecycle"
	"github.com/usmanvirk/k8s-rollout/internal/probes"
)

type Config struct {
	// Lag is how long the endpoint removal takes to reach the slowest client.
	Lag time.Duration
	// Drain and Shutdown are the application's own timings.
	Drain    time.Duration
	Shutdown time.Duration
	// Work is how long one request takes inside the handler.
	Work time.Duration
	// Clients is the number of independent proxies sending traffic.
	Clients int
	// KeepAlive reuses connections, as a real proxy often does.
	KeepAlive bool
}

type Result struct {
	Sent, OK, Failed int64
	// Errors counts failures by kind.
	Errors map[string]int64
	// ServeTook is how long the old pod took from SIGTERM to exit.
	ServeTook time.Duration
	// ServeErr is what Serve returned.
	ServeErr error
}

func (r Result) String() string {
	return fmt.Sprintf("sent=%d ok=%d failed=%d serve_took=%s", r.Sent, r.OK, r.Failed, r.ServeTook.Round(time.Millisecond))
}

func freeAddr() (string, error) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		return "", err
	}
	defer ln.Close()
	return ln.Addr().String(), nil
}

func backend(work time.Duration, t lifecycle.Timings) (*lifecycle.Lifecycle, *http.Server) {
	l := lifecycle.New(t)
	l.Ready()
	mux := http.NewServeMux()
	mux.Handle("/readyz", probes.Handler(l))
	mux.HandleFunc("GET /work", func(w http.ResponseWriter, r *http.Request) {
		time.Sleep(work)
		io.WriteString(w, "ok")
	})
	return l, &http.Server{Handler: lifecycle.Track(l, mux), ReadHeaderTimeout: 5 * time.Second}
}

func kind(err error) string {
	var op *net.OpError
	switch {
	case errors.Is(err, context.DeadlineExceeded):
		return "timeout"
	case errors.As(err, &op) && op.Op == "dial":
		return "connection refused"
	default:
		return "reset or closed mid request"
	}
}

// Run does one replacement and reports what the clients saw.
func Run(cfg Config) (Result, error) {
	if cfg.Clients <= 0 {
		cfg.Clients = 8
	}
	quiet := slog.New(slog.NewTextHandler(io.Discard, nil))

	oldAddr, err := freeAddr()
	if err != nil {
		return Result{}, err
	}
	newAddr, err := freeAddr()
	if err != nil {
		return Result{}, err
	}

	timings := lifecycle.Timings{Drain: cfg.Drain, Shutdown: cfg.Shutdown, ReadyAfter: time.Second}
	oldL, oldSrv := backend(cfg.Work, timings)
	oldSrv.Addr = oldAddr
	_, newSrv := backend(cfg.Work, timings)
	newSrv.Addr = newAddr
	go newSrv.ListenAndServe()
	defer newSrv.Close()

	sigCtx, sigterm := context.WithCancel(context.Background())
	defer sigterm()
	serveDone := make(chan error, 1)
	go func() { serveDone <- lifecycle.Serve(sigCtx, oldSrv, oldL, quiet) }()
	if err := waitUp(oldAddr); err != nil {
		return Result{}, err
	}
	if err := waitUp(newAddr); err != nil {
		return Result{}, err
	}

	var (
		res     Result
		mu      sync.Mutex
		sent    atomic.Int64
		okN     atomic.Int64
		failedN atomic.Int64
		stop    = make(chan struct{})
		wg      sync.WaitGroup
	)
	res.Errors = map[string]int64{}
	var sigNanos atomic.Int64

	for i := 0; i < cfg.Clients; i++ {
		// This client hears about the removal at a different moment.
		hears := time.Duration(0)
		if cfg.Clients > 1 {
			hears = cfg.Lag * time.Duration(i+1) / time.Duration(cfg.Clients)
		} else {
			hears = cfg.Lag
		}
		wg.Add(1)
		go func(i int, hears time.Duration) {
			defer wg.Done()
			tr := &http.Transport{DisableKeepAlives: !cfg.KeepAlive}
			defer tr.CloseIdleConnections()
			client := &http.Client{Transport: tr, Timeout: 5 * time.Second}
			n := 0
			for {
				select {
				case <-stop:
					return
				default:
				}
				// Alternate old and new while the old one is still in rotation.
				target := newAddr
				if n%2 == 0 && !heard(&sigNanos, hears) {
					target = oldAddr
				}
				n++
				sent.Add(1)
				resp, err := client.Get("http://" + target + "/work")
				if err != nil {
					failedN.Add(1)
					mu.Lock()
					res.Errors[kind(err)]++
					mu.Unlock()
					continue
				}
				io.Copy(io.Discard, resp.Body)
				resp.Body.Close()
				if resp.StatusCode == http.StatusOK {
					okN.Add(1)
				} else {
					failedN.Add(1)
					mu.Lock()
					res.Errors[fmt.Sprintf("HTTP %d", resp.StatusCode)]++
					mu.Unlock()
				}
			}
		}(i, hears)
	}

	// Steady traffic first, then the pod gets its signal.
	time.Sleep(150 * time.Millisecond)
	signalAt := time.Now()
	sigNanos.Store(signalAt.UnixNano())
	sigterm()

	select {
	case res.ServeErr = <-serveDone:
		res.ServeTook = time.Since(signalAt)
	case <-time.After(cfg.Drain + cfg.Shutdown + 10*time.Second):
		close(stop)
		wg.Wait()
		return res, errors.New("old pod did not exit")
	}
	// Keep going until the slowest client has heard, plus a little more, so
	// a pod that left early is charged for every request it refused.
	time.Sleep(time.Until(signalAt.Add(cfg.Lag + 100*time.Millisecond)))
	close(stop)
	wg.Wait()

	res.Sent, res.OK, res.Failed = sent.Load(), okN.Load(), failedN.Load()
	return res, nil
}

// heard reports whether this client has already been told to stop using the
// old pod.
func heard(sigNanos *atomic.Int64, after time.Duration) bool {
	n := sigNanos.Load()
	return n != 0 && time.Since(time.Unix(0, n)) >= after
}

func waitUp(addr string) error {
	for i := 0; i < 100; i++ {
		c, err := net.DialTimeout("tcp", addr, 100*time.Millisecond)
		if err == nil {
			c.Close()
			return nil
		}
		time.Sleep(20 * time.Millisecond)
	}
	return fmt.Errorf("%s did not come up", addr)
}
