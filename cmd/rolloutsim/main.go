// Command rolloutsim prints how many requests a pod replacement drops for a
// range of drain values, against clients that hear about the removal late.
package main

import (
	"flag"
	"fmt"
	"os"
	"time"

	"github.com/usmanvirk/k8s-rollout/internal/rollsim"
)

func main() {
	lag := flag.Duration("lag", 1*time.Second, "time for the endpoint removal to reach the slowest client")
	clients := flag.Int("clients", 8, "independent proxies sending traffic")
	work := flag.Duration("work", 20*time.Millisecond, "time one request takes")
	runs := flag.Int("runs", 3, "runs per drain value")
	flag.Parse()

	drains := []time.Duration{0, *lag / 4, *lag / 2, *lag, *lag + *lag/2, 2 * *lag}
	fmt.Printf("lag=%s clients=%d work=%s runs=%d\n\n", *lag, *clients, *work, *runs)
	fmt.Printf("%-10s %8s %8s %8s %10s\n", "drain", "sent", "failed", "fail %", "exit after")
	for _, d := range drains {
		var sent, failed int64
		var took time.Duration
		for i := 0; i < *runs; i++ {
			r, err := rollsim.Run(rollsim.Config{
				Lag: *lag, Drain: d, Shutdown: 5 * time.Second, Work: *work, Clients: *clients,
			})
			if err != nil {
				fmt.Fprintln(os.Stderr, err)
				os.Exit(1)
			}
			sent += r.Sent
			failed += r.Failed
			took += r.ServeTook
		}
		fmt.Printf("%-10s %8d %8d %7.2f%% %10s\n", d, sent, failed,
			100*float64(failed)/float64(sent), (took / time.Duration(*runs)).Round(time.Millisecond))
	}
}
