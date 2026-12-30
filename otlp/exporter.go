// Copyright 2026 Chris Molozian, and Notch Authors.
// SPDX-License-Identifier: Apache-2.0

package otlp

import (
	"bytes"
	"compress/gzip"
	"context"
	"fmt"
	"io"
	"net/http"
	"runtime/debug"
	"strconv"
	"strings"
	"sync/atomic"
	"time"

	"github.com/novabyte/notch"
	"github.com/novabyte/notch/internal/link"
)

// protobufContentType is the media type of OTLP's binary protobuf
// encoding.
const protobufContentType = "application/x-protobuf"

// modulePath is the module's path, the name of the instrumentation scope
// of every metric.
const modulePath = "github.com/novabyte/notch"

// Compression is the HTTP request body compression of an Exporter.
// The zero value is CompressionNone.
type Compression uint8

const (
	// CompressionNone sends uncompressed request bodies, the default.
	CompressionNone Compression = iota
	// CompressionGzip compresses request bodies with gzip.
	CompressionGzip
)

// String returns the name of c.
func (c Compression) String() string {
	switch c {
	case CompressionNone:
		return "none"
	case CompressionGzip:
		return "gzip"
	}
	return "Compression(" + strconv.Itoa(int(c)) + ")"
}

// Config configures an Exporter.
type Config struct {
	// Endpoint is the URL metrics are posted to, used as is, such as
	// http://localhost:4318/v1/metrics for an OpenTelemetry Collector, or
	// http://localhost:9090/api/v1/otlp/v1/metrics for Prometheus. The
	// default is http://localhost:4318/v1/metrics.
	Endpoint string
	// Header holds headers added to every request, such as Authorization.
	// The Exporter sets Content-Type and Content-Encoding itself,
	// replacing theirs.
	Header http.Header
	// Resource holds the attributes of the resource the metrics describe.
	// Without service.name, it defaults to "unknown_service:" and the name
	// of the executable (or "unknown_service" if that's unknown), as in
	// the OpenTelemetry SDKs.
	Resource map[string]string
	// Compression chooses request body compression. The default is
	// CompressionNone.
	Compression Compression
	// MaxRequestSize is the largest an export's request body may be before
	// compression, in bytes, such as the limit of an endpoint. An export
	// whose request is larger fails without sending it, with an error
	// wrapping ErrRequestTooLarge. Encoding can stop early. This is not a
	// memory limit: the exporter also keeps cached attributes, scratch
	// space and reusable buffers. It doesn't limit AppendRequest. 0, the
	// default, means no limit.
	MaxRequestSize int
	// Timeout applies once an export gets its turn, including the wait
	// for the registry and any retries. It defaults to 10 seconds. A
	// callback already running must cooperate with cancellation.
	Timeout time.Duration
	// Interval is the time between the exports of Run. The default is a
	// minute.
	Interval time.Duration
	// ExportAtStart makes Run export once as soon as it starts, rather than
	// first after one Interval, so the endpoint gets the metrics of a
	// program from its start.
	ExportAtStart bool
	// Client sends the requests. Without it, NewExporter makes a client of
	// its own on http.DefaultTransport that doesn't follow redirects: a
	// redirect is an export that failed with its status. With Client, its
	// CheckRedirect applies.
	Client *http.Client
}

// An Exporter pushes the cumulative metrics of a registry to an OTLP/HTTP
// endpoint in the binary protobuf encoding. It's safe for concurrent use;
// exports are serialized.
type Exporter struct {
	reg      *notch.Registry
	endpoint string
	header   http.Header
	client   *http.Client
	timeout  time.Duration
	interval time.Duration
	gzip     bool
	atStart  bool
	maxSize  int

	// shut is set by Shutdown, and life is canceled with it, which stops
	// Run and ends the waits before the retries of the exports in
	// progress. abort is canceled when Shutdown returns, which ends a
	// request of Run that Shutdown's context didn't wait for.
	shut     atomic.Bool
	life     context.Context
	stop     context.CancelFunc
	abort    context.Context
	abortRun context.CancelFunc
	// running is set while Run runs.
	running atomic.Bool
	// notBefore is when the last Retry-After header of a retryable failure
	// asked Run to export again at the earliest, in Unix nanoseconds, or 0
	// once a request succeeded.
	notBefore atomic.Int64

	// mu guards enc. sem holds a token while an export runs, which guards
	// the buffers of the request, and open counts the bodies reading them
	// that the transport hasn't closed yet.
	mu   gate
	enc  *encoder
	sem  gate
	open *atomic.Int32
	buf  []byte
	zbuf bytes.Buffer
	zw   *gzip.Writer
}

type gate chan struct{}

func (g gate) Lock()   { g <- struct{}{} }
func (g gate) Unlock() { <-g }

func (g gate) LockContext(ctx context.Context) bool {
	if ctx.Err() != nil {
		return false
	}
	select {
	case g <- struct{}{}:
		return true
	default:
	}
	select {
	case g <- struct{}{}:
		return true
	case <-ctx.Done():
		return false
	}
}

// NewExporter returns an Exporter of the metrics of reg, configured by cfg.
// Its error wraps notch.ErrInvalid if reg is nil or if, in cfg, the
// endpoint isn't an http or https URL, a header's name or value is invalid,
// the timeout, interval or maximum request size is negative, or the
// compression isn't one of the Compression constants.
func NewExporter(reg *notch.Registry, cfg Config) (*Exporter, error) {
	if reg == nil {
		return nil, fmt.Errorf("%w: nil registry", notch.ErrInvalid)
	}
	s, err := resolve(cfg)
	if err != nil {
		return nil, err
	}
	e := &Exporter{
		reg:      reg,
		endpoint: s.endpoint,
		header:   s.header,
		client:   cfg.Client,
		timeout:  s.timeout,
		interval: s.interval,
		gzip:     s.gzip,
		atStart:  cfg.ExportAtStart,
		maxSize:  cfg.MaxRequestSize,
		mu:       make(gate, 1),
		sem:      make(gate, 1),
		open:     new(atomic.Int32),
	}
	version := moduleVersion()
	e.life, e.stop = context.WithCancel(context.Background())
	e.abort, e.abortRun = context.WithCancel(context.Background())
	e.header.Set("Content-Type", protobufContentType)
	if e.header.Get("User-Agent") == "" {
		e.header.Set("User-Agent", userAgent(version))
	}
	if e.gzip {
		e.header.Set("Content-Encoding", "gzip")
		e.zw, _ = gzip.NewWriterLevel(io.Discard, gzip.BestSpeed)
	} else {
		e.header.Del("Content-Encoding")
	}
	// With its own client, the transport sends a request again on a new
	// connection if the server closed the one it was sent on, as it does
	// an idle one, only if it's idempotent, as an export is. A nil value
	// isn't sent, but a Config.Client's round tripper, such as one that
	// signs requests, would see it. A redirect could send the headers,
	// such as an API key, to another host, or the request as a GET.
	if e.client == nil {
		if _, ok := e.header["Idempotency-Key"]; !ok {
			e.header["Idempotency-Key"] = nil
		}
		e.client = &http.Client{CheckRedirect: noRedirect}
	}
	// The registry's recorded start, rather than a reading of the clock
	// less the time since it, so start times are those of scrapes.
	start, _ := link.Clock(reg)
	e.enc = newEncoder(s.resource, modulePath, version, start)
	return e, nil
}

// noRedirect is the CheckRedirect of the clients NewExporter makes, which
// return a redirect as the response. For 307 and 308 redirects, net/http
// calls GetBody before CheckRedirect, so close the unsent copy here.
func noRedirect(req *http.Request, _ []*http.Request) error {
	if req.Body != nil {
		_ = req.Body.Close()
	}
	return http.ErrUseLastResponse
}

// userAgent returns the User-Agent of the requests of this module at the
// version v, which the OTLP specification asks for, without its v.
func userAgent(v string) string {
	if v == "" {
		return "novabyte-notch-otlp"
	}
	return "novabyte-notch-otlp/" + strings.TrimPrefix(v, "v")
}

// moduleVersion returns the version of this module the program was built
// with, or "" if unknown.
func moduleVersion() string {
	bi, ok := debug.ReadBuildInfo()
	if !ok {
		return ""
	}
	return buildVersion(bi)
}

// buildVersion returns the version of this module in bi, the main module
// or a dependency: if it's replaced, the version of its replacement, which
// a directory doesn't have, and "" if it's unknown or (devel).
func buildVersion(bi *debug.BuildInfo) string {
	for _, m := range append([]*debug.Module{&bi.Main}, bi.Deps...) {
		if m.Path != modulePath {
			continue
		}
		if m.Replace != nil {
			m = m.Replace
		}
		if m.Version == "(devel)" {
			return ""
		}
		return m.Version
	}
	return ""
}

// AppendRequest appends the metrics of the registry to b as an OTLP
// ExportMetricsServiceRequest in the binary protobuf encoding, and returns
// the extended buffer. It scrapes the registry as Registry.AppendText does,
// and with a large enough buffer it doesn't allocate either, once every
// labeled series has its cached attributes. It suits other transports,
// such as OTLP/gRPC. The request isn't byte for byte what a protobuf
// library would encode, since the lengths of large messages are padded,
// but protobuf parsers read it the same.
func (e *Exporter) AppendRequest(b []byte) []byte {
	e.mu.Lock()
	defer e.mu.Unlock()
	b, _ = e.enc.encode(context.Background(), b, e.reg, time.Now(), false)
	return b
}

// Export pushes the metrics of the registry once. It sends nothing if no
// family has a series.
//
// It retries a request that failed to connect, lost its connection, timed
// out or got a 429, 502, 503 or 504 response, the status codes the OTLP
// specification says to retry, after the delay the response's Retry-After
// header asks for, or else an exponential backoff with jitter that starts
// at about a second. It doesn't retry other responses, such as a 408. It
// stops when the next attempt wouldn't start before the timeout or the
// deadline of ctx, whichever comes first.
//
// The error is a *StatusError if the endpoint answered with a status other
// than 2xx, and a *PartialSuccessError if it accepted the request but
// rejected data points. A warning the endpoint returned without rejecting
// any isn't an error (Run passes it on, see Run). If the request was sent
// more than once, the error is a *RetryError wrapping the last one. If the
// request is larger than Config.MaxRequestSize, the error wraps
// ErrRequestTooLarge, and nothing is sent. After Shutdown, the error is
// ErrShutdown, and nothing is sent. Errors show the endpoint without its
// password and the values of its query, which may hold credentials.
//
// Exports are serialized. If ctx is done while waiting for another
// export, the encoder or the registry, Export returns an error wrapping
// ctx.Err() without sending a request. Export is also how to flush: it
// sends the latest values when it's called, and returns once the endpoint
// has answered.
func (e *Exporter) Export(ctx context.Context) error {
	_, err := e.export(ctx, false)
	return err
}

// Run exports every Config.Interval until ctx is done or Shutdown is
// called, and passes the error of each failed export to onError, if it
// isn't nil, and the warning of an endpoint that accepted every data
// point, as a *PartialSuccessError whose Rejected is 0. The deadline
// for each export, including retries, is one interval after it starts.
// A func or OnCollect function that panics fails the export, and
// Run passes the panic on as an error. With Config.ExportAtStart, Run
// exports once as it starts too.
//
// If the Retry-After header of a 429, 502, 503 or 504 response asked to
// wait past the time an export is due, Run waits for it, or if it's past
// the next one, skips the export and passes onError an error that says
// until when. Run waits at most Config.Interval or 30 seconds, whichever
// is longer, after such a response, and not at all after a request that
// succeeded since.
//
// To send the latest values when shutting down, call Shutdown, which stops
// Run and exports one last time. Shutdown lets a request of Run in
// progress end, so the endpoint doesn't get the same values twice, but
// stops it from waiting to retry. Run returns nil once its export in
// progress ended, if any. Called after Shutdown, it returns ErrShutdown at
// once, and called while another Run of the Exporter runs, ErrRunning,
// without exporting.
func (e *Exporter) Run(ctx context.Context, onError func(error)) error {
	if e.shut.Load() {
		return ErrShutdown
	}
	if !e.running.CompareAndSwap(false, true) {
		return ErrRunning
	}
	defer e.running.Store(false)
	if e.atStart {
		if ctx.Err() != nil {
			return nil
		}
		e.runExport(ctx, time.Now(), onError)
	}
	t := time.NewTicker(e.interval)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return nil
		case <-e.life.Done():
			return nil
		case <-t.C:
			// Not the tick's time, which is past if onError took long.
			e.runExport(ctx, time.Now(), onError)
		}
	}
}

// runExport is an export of Run at now, which ends when the next one is
// due, and passes its error or warning to onError unless ctx is done or
// Shutdown was called.
func (e *Exporter) runExport(ctx context.Context, now time.Time, onError func(error)) {
	var warn, err error
	defer func() {
		if r := recover(); r != nil {
			if re, ok := r.(error); ok {
				err = fmt.Errorf("notch: otlp: export panicked: %w", re)
			} else {
				err = fmt.Errorf("notch: otlp: export panicked: %v", r)
			}
		}
		if err == nil {
			err = warn
		}
		if err != nil && onError != nil && ctx.Err() == nil && !e.shut.Load() {
			onError(err)
		}
	}()
	due := now.Add(e.interval)
	if nb := time.Unix(0, e.notBefore.Load()); nb.After(now) {
		if !nb.Before(due) {
			err = fmt.Errorf("notch: otlp: export skipped, since the endpoint asked to wait until %s", nb.UTC().Format(time.RFC3339Nano))
			return
		}
		if !e.wait(ctx, time.Until(nb), false) {
			return
		}
	}
	ectx, cancel := context.WithDeadline(ctx, due)
	defer cancel()
	defer context.AfterFunc(e.abort, cancel)()
	warn, err = e.export(ectx, false)
}

// Shutdown stops the exporter and exports the latest values one last
// time. It stops Run and the waits before the retries of the exports in
// progress, and waits for those exports to end, unless ctx is done first:
// it then returns an error wrapping ctx's, without exporting, and cancels
// the request of Run in progress, if any. Then it exports as Export does,
// with ctx and Config.Timeout, and returns the error of that export. After
// it, Export, Run and Shutdown do nothing, and Export and Shutdown return
// ErrShutdown.
func (e *Exporter) Shutdown(ctx context.Context) error {
	if !e.shut.CompareAndSwap(false, true) {
		return ErrShutdown
	}
	e.stop()
	defer e.abortRun()
	_, err := e.export(ctx, true)
	return err
}
