package rollsim_test

import (
	"testing"
	"time"

	"github.com/usmanvirk/k8s-rollout/internal/rollsim"
)

func base() rollsim.Config {
	return rollsim.Config{
		Lag: 400 * time.Millisecond, Shutdown: 2 * time.Second,
		Work: 20 * time.Millisecond, Clients: 8,
	}
}

// The control. With no drain the old pod closes its listener at once, and
// every client that has not heard yet is refused.
func TestNoDrainDropsRequests(t *testing.T) {
	c := base()
	c.Drain = 0
	res, err := rollsim.Run(c)
	if err != nil {
		t.Fatal(err)
	}
	t.Log(res, res.Errors)
	if res.Failed == 0 {
		t.Fatalf("no failures with Drain=0 and Lag=%s, so the simulation shows nothing: %v", c.Lag, res)
	}
	if res.Errors["connection refused"] == 0 {
		t.Fatalf("expected refused connections, got %v", res.Errors)
	}
}

// A drain longer than the lag means every client has moved before the
// listener closes.
func TestDrainLongerThanLagDropsNothing(t *testing.T) {
	c := base()
	c.Drain = c.Lag + 300*time.Millisecond
	res, err := rollsim.Run(c)
	if err != nil {
		t.Fatal(err)
	}
	t.Log(res)
	if res.Failed != 0 || res.ServeErr != nil {
		t.Fatalf("failed=%d serveErr=%v errors=%v", res.Failed, res.ServeErr, res.Errors)
	}
	if res.OK < 100 {
		t.Fatalf("only %d requests, too few to mean anything", res.OK)
	}
	if res.ServeTook < c.Drain {
		t.Fatalf("exited after %s, before the %s drain", res.ServeTook, c.Drain)
	}
}

// A drain shorter than the lag is the tuning mistake the README warns about:
// better than nothing, still not zero.
func TestDrainShorterThanLagStillDrops(t *testing.T) {
	c := base()
	c.Lag = 800 * time.Millisecond
	c.Drain = 100 * time.Millisecond
	res, err := rollsim.Run(c)
	if err != nil {
		t.Fatal(err)
	}
	t.Log(res, res.Errors)
	if res.Failed == 0 {
		t.Fatalf("a 100ms drain against 800ms of lag dropped nothing: %v", res)
	}
}

func TestKeepAliveClientsAlsoSurviveAGoodDrain(t *testing.T) {
	c := base()
	c.KeepAlive = true
	c.Drain = c.Lag + 300*time.Millisecond
	res, err := rollsim.Run(c)
	if err != nil {
		t.Fatal(err)
	}
	t.Log(res, res.Errors)
	if res.Failed != 0 {
		t.Fatalf("failed=%d %v", res.Failed, res.Errors)
	}
}
