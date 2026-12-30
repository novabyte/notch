// Copyright 2026 Chris Molozian, and Notch Authors.
// SPDX-License-Identifier: Apache-2.0

// Package overload protects a server from overload with heuristics it reads
// out of the server's notch metrics: a Throttle admits requests through a
// token bucket whose rate it adapts several times a second, and sheds the
// rest, answering each in the protocol it speaks (HTTP, gRPC, gRPC-Web or
// Connect).
//
// The package is experimental, which is why it lives under x/: its
// controller and defaults come from simulations and a few runs against a
// real server, and it's outside the compatibility promise of notch's
// module, so its API and behavior may change in any release, v1.0.0 and
// later ones included.
//
// # Heuristics
//
// A Heuristic names a Signal and a threshold above which the signal means
// overload. A signal is the value of a function (Func), or one the throttle
// reads from its scope's registry: a gauge, the rate of a counter, a
// quantile or mean of the observations a histogram counted since the
// previous step, or the time requests spend in the server by Little's law
// (InFlight). A step reads only the families its signals name, without
// formatting or parsing anything, and runs the funcs and collectors that
// fill them, but no OnCollect function: a value a program refreshes in an
// OnCollect function is as old as the last scrape, so read it with a Func
// signal instead. A signal that names a metric the registry doesn't have,
// or one its type doesn't fit, is never hot (see Reading.Unresolved).
//
// Prefer heuristics of saturation, which measure how far a resource the
// server limits, such as its workers, its database connections or its
// CPUs, is saturated. SaturationHeuristics reads the time requests waited
// for the resource, the requests waiting for it or holding it, and the Go
// scheduler's latency. Requests wait only once the resource is saturated,
// so as long as the server reads a request before it takes the resource and
// releases the resource before it writes the response, neither slow clients
// nor slow requests, as when a dependency slows down, make the throttle shed
// while the resource has room.
//
// Heuristics of latency, such as ServerHeuristics' p99 of the requests that
// httpmetrics records, need no metrics beyond those a server already has,
// but they're hot whenever requests are slow, whatever the cause: a few
// clients that send or read slowly, streams, or a slow dependency make the
// throttle shed every client's requests while the server has capacity to
// spare. Use them only where a request's latency is the server's own work,
// as behind a proxy that buffers requests and responses, with streams left
// out (see Signal.Where), and with a target several times what requests
// take in normal operation. ConcurrencyHeuristic, which reads httpmetrics'
// requests in flight, has the same weakness.
//
// # Throttle
//
// A Throttle adapts its limit at every step of its control loop (Run):
//
//   - a hot step cuts the limit to a fraction of the server's throughput (a
//     Signal too, or the rate of the requests the throttle admits), deeper
//     the hotter its hottest heuristic, and melts the throttle's fuse; with
//     Binary heuristics, such as a wait, a step where only others are hot
//     means slow requests that don't queue, and neither cuts nor melts (see
//     Report.Slow);
//   - the other steps raise the limit, faster the further the heuristics are
//     from their thresholds, until the server completes well under it
//     without sheds, and the throttle stops limiting;
//   - when the cuts don't bring the heuristics back under their thresholds,
//     the fuse blows, and the throttle holds the limit at a fraction of
//     what the server completed before the cuts, until the fuse heals.
//
// The throttle fails open: once Run returns or a step panics it stops
// limiting (at MaxLimit), and if nothing has stepped it for a few
// Intervals it admits every request.
//
// Until the first hot step, the limit is unlimited and Allow costs an
// atomic load and the increment of a striped counter. Admit takes a Request
// with two more rules while the throttle limits: a client (Request.Key)
// that asks for more than its fair share of the limit gets only that share,
// and Critical requests are always admitted while Low ones are shed before
// Normal ones. ThrottleConfig.DryRun counts the requests the throttle would
// have shed, but sheds none.
//
// # HTTP, gRPC and ConnectRPC servers
//
// Wrap installs the throttle in an HTTP server, outside httpmetrics, so
// that the requests it sheds don't count in its metrics, and inside CORS
// middleware. It answers the requests it sheds with the status unavailable
// in the protocol they speak, with retry hints, so a gRPC or ConnectRPC
// server needs only its handler wrapped, and the package needs neither. It
// never sheds OPTIONS requests (see Throttle.Wrap); health checks and
// scrapes of the server's metrics need Classify to make them Critical. With
// handlers that record worker_wait_seconds and worker_requests about the
// workers they take (see the example of SaturationHeuristics):
//
//	reg := notch.NewRegistry()
//	collectors.RegisterGoRuntimeMetrics(reg.Scope())
//	server := notch.Must(httpmetrics.NewServer(reg.Scope()))
//	throttle := notch.Must(overload.NewThrottle(reg.Scope(), overload.ThrottleConfig{
//		Heuristics: overload.SaturationHeuristics(100*time.Millisecond, "worker_wait_seconds", "worker_requests"),
//		Throughput: overload.HTTPThroughput(),
//		Classify: func(r *http.Request) overload.Request {
//			switch r.URL.Path {
//			case "/grpc.health.v1.Health/Check", "/healthz", "/metrics":
//				return overload.Request{Priority: overload.Critical}
//			}
//			return overload.Request{Key: r.Header.Get("X-Api-Key")}
//		},
//	}))
//	go throttle.Run(ctx)
//	mux := http.NewServeMux()
//	mux.Handle(greetv1connect.NewGreetServiceHandler(greeter))
//	mux.Handle("GET /metrics", reg.Handler())
//	http.ListenAndServe(":8080", throttle.Wrap(server.Wrap(mux)))
//
// The throttle admits a streaming RPC once, when it starts, and doesn't cut
// it later.
package overload
