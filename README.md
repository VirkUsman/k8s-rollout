# k8s-rollout

_Built with AI assistance._

Why a rolling deploy returns 502s, and the shutdown sequence that stops it.

Go 1.23, no dependencies outside the standard library.

```
internal/lifecycle/lifecycle.go  the states, and what readiness means in each
internal/lifecycle/server.go     the shutdown order
internal/probes/                 the three endpoints the kubelet calls
deploy/deployment.yaml           the manifest, with a test holding it to the code
cmd/probed/
```

## The thing that is counter-intuitive

When a pod is deleted, two things happen at the same moment and **neither
waits for the other**:

- the kubelet sends SIGTERM
- the endpoints controller starts removing the pod from the Service

The second has to reach every kube-proxy and every ingress in the cluster,
which takes a moment. During that moment the pod is still being sent new
connections, and those connections are being routed correctly.

So a service that exits promptly on SIGTERM is refusing requests that were
sent to it on purpose. That is what 502s during a rollout are, and it is
exactly what `signal.NotifyContext` plus `srv.Shutdown` gives you.

The fix reads wrong until you see why: **on SIGTERM, fail readiness and
then keep serving.**

    1. fail readiness          the pod starts leaving the Service
    2. keep serving, 5s        the removal has not reached everybody yet
    3. close the listener      in-flight requests finish, up to 20s
    4. exit

Here it is happening:

    === while serving ===
      readyz:   {"status":"ok","state":"serving"}
      healthz:  {"status":"ok","state":"serving"}

    === start a 4 second request, then send SIGTERM ===
    === during the drain ===
      readyz:   {"status":"unavailable","state":"draining","in_flight":2}
      healthz:  {"status":"ok","state":"draining","in_flight":2}
      new work: HTTP 200
      in-flight request returned: worked for 4s

Readiness is already failing. Liveness is not. New work is still answered.
The four second request that was running when the signal arrived finished.

## Three probes, three questions

Conflating them is the second way a rollout goes wrong, and the worse one,
because it turns a dependency outage into a cluster-wide restart loop.

| | question | what failing means | checks dependencies |
|---|---|---|---|
| `/startupz` | has it finished starting? | wait longer, then restart | no |
| `/healthz` | is it stuck? | **restart it** | **never** |
| `/readyz` | should it get traffic? | take it out of the Service | yes |

**Liveness must not check the database.** The only response to liveness
failing is a restart, and restarting every pod does not bring a database
back; it loses all the warm state and adds a thundering herd to a system
that is already struggling. There is a test asserting liveness passes while
a dependency is down, and another asserting the manifest does not point
both probes at the same path.

**A draining pod is still live.** Failing liveness during a drain asks the
kubelet to kill a pod that is deliberately finishing work.

**The startup probe exists so liveness can be impatient.** Without it, a
slow start forces a long `initialDelaySeconds` on liveness, which also
delays detecting a hang for the whole life of the pod.

## The manifest is tested against the code

`terminationGracePeriodSeconds` has to be longer than drain plus shutdown.
When it expires the kubelet sends SIGKILL and whatever is running is cut
off mid-response.

Nothing makes those two agree. They are in different files, reviewed by
different people, and the symptom of them drifting is requests cut off
during a deploy weeks later, with nothing in the diff that looks related.
So the two are compared, in a test:

    terminationGracePeriodSeconds is 15s, and the application needs 30s
    (a 5s drain plus a 20s shutdown plus a margin). SIGKILL would arrive
    mid request.

Four more hold the manifest to things that are easy to get wrong:

- `maxUnavailable: 0`, or a rollout removes capacity before it adds any,
  which on three replicas is losing a third of the fleet every deploy.
- liveness and readiness on different paths.
- every probe path is one the service actually serves.
- the liveness `failureThreshold` is at least 3. One failed probe is a
  blip, and restarting on a blip turns a busy afternoon into an outage.
- no CPU limit. A CPU limit throttles the container at its quota even on
  an idle node, and the symptom is p99 latency nobody can explain. Memory
  is limited, because that failure mode takes the node with it.

Parsed with a regular expression rather than a YAML library: pulling in a
dependency to read four numbers out of one file is the worse trade.

## Watching a rollout

    go run ./cmd/probed -drain 3s -shutdown 10s

    curl localhost:8080/readyz
    curl "localhost:8080/work?ms=4000" &   # then send SIGTERM and watch

    go run ./cmd/probed -dependency-down   # readyz fails, healthz does not
    go run ./cmd/probed -startup-work 10s  # watch the startup probe

The binary prints the grace period the manifest needs, so nobody has to
work it out:

    "terminationGracePeriodSeconds_needed": 30

## Tests

    go test -race ./...     33 tests, 33 passed, 0 skipped, no cluster, no network

Last run: `go test -race -count=1 -json ./...` on an Apple M1 Max, Go 1.27.

| Package | What it holds |
|---|---|
| `internal/lifecycle` | state machine, drain ordering, in-flight finish, a rollout under load, and the manifest tests |
| `internal/probes` | the three endpoints, caching headers, a slow dependency |
| `internal/rollsim` | the late-clients simulation below |
| `cmd/probed` | builds the real binary, sends a real SIGTERM, checks the exit |

`TestNoRequestIsDroppedThroughAWholeRollout` runs eight clients in a loop
against a real listener, drains the pod underneath them, and requires zero
failures.

`cmd/probed` tests start the compiled binary as a child process. One sends
SIGTERM while a 1.5 s request is running and requires: `/readyz` is 503 during
the drain, `/healthz` is 200, new work is still answered, the binary does not
exit before the drain ends, the running request completes, the exit code is 0.
Two more check the startup probe and that `-dependency-down` fails readiness
and never liveness.

The manifest tests were checked by breaking the manifest three ways and
confirming three failures, and CI repeats that on every push.

## Does the drain actually remove the 502s

The earlier tests prove the order. They do not show what the drain buys,
because a test client on localhost hears about everything instantly. So
`internal/rollsim` runs two pods on the real lifecycle code and eight clients
that each stop using the old pod only at some moment between 0 and `lag` after
SIGTERM, which is what kube-proxies and ingresses do. Each client sends a new
connection per request, alternating old and new pod. No cluster is involved.

    go run ./cmd/rolloutsim -lag 1s

    lag=1s clients=8 work=20ms runs=3

    drain          sent   failed   fail % exit after
    0s             1887      570   30.21%       17ms
    250ms          1616      322   19.93%      265ms
    500ms          1454      157   10.80%      508ms
    1s             1330        0    0.00%     1.007s
    1.5s           1743        0    0.00%     1.501s
    2s             2243        0    0.00%         2s

All failures were `connection refused` on the old pod. Drain 0 is what
`signal.NotifyContext` plus `srv.Shutdown` does. Failure share falls as the drain
approaches the lag and is zero once the drain covers it. The 1 s lag is an
assumption of the simulation, not a measurement of any cluster, and 30% is that
simulation's figure (half of all requests go to the old pod), not a prediction
for yours.

A second check, outside the simulation: the image run in Docker with
`DRAIN=3s`, a 2.5 s request in flight, then `docker stop`. The stop took 3.15 s,
the exit code was 0 and the request returned `worked for 2.5s`.

## Benchmarks

    go test -run '^$' -bench . -benchmem ./internal/...

Apple M1 Max, 10 cores, Go 1.27, `RunParallel` over 10 procs, one run:

| Benchmark | ns/op | allocs/op |
|---|---|---|
| `/healthz` handler | 682 | 16 |
| `/readyz`, no checks | 715 | 16 |
| `/readyz`, five checks | 825 | 16 |
| `/startupz` | 521 | 12 |
| handler wrapped in `Track` | 146 | 3 |
| the same handler, bare | 1.1 | 1 |

These include building the JSON body. A kubelet probes every few seconds, so
the cost is irrelevant at probe rates. `Track` adds roughly 145 ns per request
under ten-way contention on one atomic counter, which is the price of knowing
how many requests were in flight when a shutdown timed out.

## Docker

    docker build -t probed:local .
    docker run --rm -p 8080:8080 -e DRAIN=3s probed:local
    docker compose up -d && docker compose stop     # SIGTERM, then the drain

The image is a static binary on `scratch`, user 10001, matching the manifest's
security context.

## Not covered

**No cluster test.** The drain window is a guess until it is measured
against a real cluster: five seconds is a starting point, and the thing to
raise when a rollout still shows 502s. `doc/drain-timing.md` has how to
measure it and why the number is usually larger than people expect.

**Nothing about connection reuse.** A client holding a keep-alive
connection to a draining pod keeps using it, and `Shutdown` closes idle
ones but waits for active ones. A long-lived connection pool needs more
than this.

**No gRPC.** gRPC keeps long-lived connections and needs `GOAWAY`, which
is a different shutdown entirely.
