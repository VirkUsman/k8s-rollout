package main

import (
	"bytes"
	"io"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"
)

func TestEnvDur(t *testing.T) {
	t.Setenv("X_OK", "750ms")
	t.Setenv("X_BAD", "soon")
	if got := envDur("X_OK", time.Second); got != 750*time.Millisecond {
		t.Fatalf("got %s", got)
	}
	if got := envDur("X_BAD", time.Second); got != time.Second {
		t.Fatalf("a bad value should fall back, got %s", got)
	}
	if got := envDur("X_UNSET_XYZ", 3*time.Second); got != 3*time.Second {
		t.Fatalf("got %s", got)
	}
}

func freePort(t *testing.T) string {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	return ln.Addr().String()
}

func status(url string) (int, string) {
	resp, err := http.Get(url)
	if err != nil {
		return 0, err.Error()
	}
	defer resp.Body.Close()
	b, _ := io.ReadAll(resp.Body)
	return resp.StatusCode, string(b)
}

// The real binary, the real signal. This is the only test that proves
// signal.NotifyContext is wired to the drain and that the process exits 0.
func TestBinaryDrainsOnSIGTERM(t *testing.T) {
	bin := filepath.Join(t.TempDir(), "probed")
	if out, err := exec.Command("go", "build", "-o", bin, ".").CombinedOutput(); err != nil {
		t.Fatalf("build: %v\n%s", err, out)
	}
	addr := freePort(t)
	cmd := exec.Command(bin, "-addr", addr, "-drain", "1s", "-shutdown", "5s")
	var logs bytes.Buffer
	cmd.Stdout, cmd.Stderr = &logs, &logs
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	exited := make(chan error, 1)
	go func() { exited <- cmd.Wait() }()
	t.Cleanup(func() { _ = cmd.Process.Kill() })

	base := "http://" + addr
	deadline := time.Now().Add(5 * time.Second)
	for {
		if code, _ := status(base + "/readyz"); code == 200 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("never became ready\n%s", logs.String())
		}
		time.Sleep(25 * time.Millisecond)
	}

	// A request still running when the signal arrives.
	type res struct {
		code int
		body string
	}
	inflight := make(chan res, 1)
	go func() {
		c, b := status(base + "/work?ms=1500")
		inflight <- res{c, b}
	}()
	time.Sleep(100 * time.Millisecond)

	signalled := time.Now()
	if err := cmd.Process.Signal(syscall.SIGTERM); err != nil {
		t.Fatal(err)
	}
	time.Sleep(200 * time.Millisecond)

	if code, _ := status(base + "/readyz"); code != http.StatusServiceUnavailable {
		t.Fatalf("readyz during the drain = %d, want 503", code)
	}
	if code, _ := status(base + "/healthz"); code != 200 {
		t.Fatalf("healthz during the drain = %d, want 200", code)
	}
	if code, _ := status(base + "/work?ms=10"); code != 200 {
		t.Fatalf("new work during the drain = %d, want 200", code)
	}

	select {
	case err := <-exited:
		if err != nil {
			t.Fatalf("exit: %v\n%s", err, logs.String())
		}
	case <-time.After(10 * time.Second):
		t.Fatalf("did not exit\n%s", logs.String())
	}
	if took := time.Since(signalled); took < time.Second {
		t.Fatalf("exited after %s, before the 1s drain ended", took)
	}
	r := <-inflight
	if r.code != 200 || !strings.Contains(r.body, "worked for 1.5s") {
		t.Fatalf("the in-flight request got %d %q", r.code, r.body)
	}
	if !strings.Contains(logs.String(), "stopped cleanly") {
		t.Fatalf("no clean stop in the logs:\n%s", logs.String())
	}
	_ = os.Remove(bin)
}

func TestStartupWorkKeepsStartupProbeFailing(t *testing.T) {
	bin := filepath.Join(t.TempDir(), "probed")
	if out, err := exec.Command("go", "build", "-o", bin, ".").CombinedOutput(); err != nil {
		t.Fatalf("build: %v\n%s", err, out)
	}
	addr := freePort(t)
	cmd := exec.Command(bin, "-addr", addr, "-startup-work", "800ms", "-drain", "0s", "-shutdown", "1s")
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = cmd.Process.Kill(); _ = cmd.Wait() })
	base := "http://" + addr
	for i := 0; i < 100; i++ {
		if code, _ := status(base + "/healthz"); code == 200 {
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	if code, _ := status(base + "/startupz"); code != 503 {
		t.Fatalf("startupz while starting = %d, want 503", code)
	}
	if code, _ := status(base + "/healthz"); code != 200 {
		t.Fatalf("healthz while starting = %d, want 200", code)
	}
	time.Sleep(900 * time.Millisecond)
	if code, _ := status(base + "/startupz"); code != 200 {
		t.Fatalf("startupz after startup = %d, want 200", code)
	}
}

func TestDependencyDownFailsReadinessOnly(t *testing.T) {
	bin := filepath.Join(t.TempDir(), "probed")
	if out, err := exec.Command("go", "build", "-o", bin, ".").CombinedOutput(); err != nil {
		t.Fatalf("build: %v\n%s", err, out)
	}
	addr := freePort(t)
	cmd := exec.Command(bin, "-addr", addr, "-dependency-down", "-drain", "0s", "-shutdown", "1s")
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = cmd.Process.Kill(); _ = cmd.Wait() })
	base := "http://" + addr
	for i := 0; i < 100; i++ {
		if code, _ := status(base + "/healthz"); code == 200 {
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	time.Sleep(100 * time.Millisecond)
	code, body := status(base + "/readyz")
	if code != 503 || !strings.Contains(body, "database") {
		t.Fatalf("readyz = %d %s", code, body)
	}
	if code, _ := status(base + "/healthz"); code != 200 {
		t.Fatalf("healthz = %d, a dependency outage must not fail liveness", code)
	}
}
