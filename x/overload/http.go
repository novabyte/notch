// Copyright 2026 Chris Molozian, and Notch Authors.
// SPDX-License-Identifier: Apache-2.0

package overload

import (
	"encoding/binary"
	"math/rand/v2"
	"net/http"
	"strconv"
	"strings"
	"time"
)

// The parts of the responses to shed requests, built once. Each header
// value is a slice of capacity 1, so that Header.Add copies it.
var (
	plainType         = []string{"text/plain; charset=utf-8"}
	jsonType          = []string{"application/json"}
	statusUnavailable = []string{"14"}
	messageOverloaded = []string{"overloaded"}
	plainBody         = []byte("overloaded\n")
	connectUnaryBody  = []byte(`{"code":"unavailable","message":"overloaded"}`)
	connectEndStream  = endStream(`{"error":{"code":"unavailable","message":"overloaded"}}`)
)

// echoTypes are the Content-Type values of the gRPC, gRPC-Web and Connect
// streaming requests of the codecs gRPC and ConnectRPC ship, which their
// shed responses repeat.
var echoTypes = [][]string{
	{"application/grpc"}, {"application/grpc+proto"}, {"application/grpc+json"},
	{"application/grpc-web"}, {"application/grpc-web+proto"}, {"application/grpc-web+json"},
	{"application/grpc-web-text"}, {"application/grpc-web-text+proto"},
	{"application/connect+proto"}, {"application/connect+json"},
}

// echoType returns the Content-Type header value of the response to a
// request whose Content-Type values are ct, the first t: one of echoTypes,
// or for another codec, the request's own value, resliced so that a
// handler that adds to it can't change the request's. Clients send the
// types in lower case, so it looks for an exact match before one that
// ignores case.
func echoType(ct []string, t string) []string {
	for _, e := range echoTypes {
		if e[0] == t {
			return e
		}
	}
	for _, e := range echoTypes {
		if strings.EqualFold(e[0], t) {
			return e
		}
	}
	return ct[:1:1]
}

// hasPrefixFold reports whether s starts with prefix, ignoring case.
func hasPrefixFold(s, prefix string) bool {
	if strings.HasPrefix(s, prefix) {
		return true
	}
	return len(s) >= len(prefix) && strings.EqualFold(s[:len(prefix)], prefix)
}

// rpcType matches a media type, with or without a +codec. Don't answer
// unrelated types such as application/grpc-websocket with an HTTP 200.
func rpcType(t, base string) bool {
	return hasPrefixFold(t, base) && (len(t) == len(base) || t[len(base)] == '+')
}

// endStream returns the Connect protocol's end-of-stream message of msg.
func endStream(msg string) []byte {
	b := make([]byte, 5+len(msg))
	b[0] = 2
	binary.BigEndian.PutUint32(b[1:5], uint32(len(msg)))
	copy(b[5:], msg)
	return b
}

// hintVariants is the number of jittered variants of the retry hints.
const hintVariants = 8

// retryHints are the header values that tell the clients of shed requests
// when to retry, rebuilt by Step when they change: hintVariants variants
// spread evenly from after to twice after, so that the clients shed at
// once don't all retry at once, as when the fuse heals. Retry-After has
// whole seconds, so its variants spread from after rounded up to a whole
// second, at least 1, to twice that: 1 or 2 for an after under a second.
type retryHints struct {
	after   time.Duration
	seconds [hintVariants][]string // Retry-After
	millis  [hintVariants][]string // grpc-retry-pushback-ms
}

func newRetryHints(after time.Duration) *retryHints {
	h := &retryHints{after: after}
	secs := max(1, int64((after+time.Second-1)/time.Second))
	for i := range hintVariants {
		d := after + after*time.Duration(i)/hintVariants
		h.seconds[i] = []string{strconv.FormatInt(secs+(secs*int64(i)+hintVariants/2)/hintVariants, 10)}
		h.millis[i] = []string{strconv.FormatInt(max(1, d.Milliseconds()), 10)}
	}
	return h
}

// Wrap returns a handler that calls next for the requests the throttle
// admits, as ThrottleConfig.Classify describes them, and answers the others
// in the protocol they speak, chosen by their Content-Type (matched without
// regard to case), without allocating:
//
//   - gRPC (application/grpc or application/grpc+...): 200 with no body,
//     grpc-status 14 (UNAVAILABLE), grpc-message overloaded and
//     grpc-retry-pushback-ms, which gRPC clients with a retry policy wait
//     for before they retry;
//   - gRPC-Web (application/grpc-web or application/grpc-web-text, with
//     optional +codec): 200 with no body, grpc-status 14 and grpc-message
//     overloaded;
//   - Connect streaming (application/connect+...): 200 with one
//     end-of-stream message whose error is unavailable, overloaded;
//   - Connect unary (with a Connect-Protocol-Version header, or a GET with
//     connect=v1 in its query): 503 with the JSON error
//     {"code":"unavailable","message":"overloaded"} and Retry-After;
//   - any other request: 503 with the text overloaded and Retry-After.
//
// The retry hints are the throttle's Interval, or while its fuse is blown
// how long until it heals, each response's picked at random between that
// and twice that, so that the clients shed at once spread their retries.
// ConnectRPC's and gRPC's clients read each of these responses as the
// status unavailable, so a ConnectRPC or gRPC server needs nothing more
// than its handler wrapped:
//
//	mux := http.NewServeMux()
//	mux.Handle(greetv1connect.NewGreetServiceHandler(greeter))
//	http.ListenAndServe(":8080", throttle.Wrap(server.Wrap(mux)))
//
// The header values of the responses are shared by every response, so
// middleware may replace them (Header.Set) or add to them (Header.Add), but
// must not change their elements in place.
//
// Wrap admits OPTIONS requests, such as CORS preflights, as Critical, so a
// handler that doesn't check the method, and serves an OPTIONS request as
// it would a GET, serves it without the throttle limiting it: route by
// method, as http.ServeMux does with patterns such as "GET /items", or
// answer OPTIONS apart. Admit health checks and scrapes of the server's
// metrics as Critical too, so that a busy server isn't restarted or blind:
//
//	Classify: func(r *http.Request) overload.Request {
//		switch r.URL.Path {
//		case "/healthz", "/readyz", "/metrics":
//			return overload.Request{Priority: overload.Critical}
//		}
//		return overload.Request{Key: r.Header.Get("X-Api-Key")}
//	},
//
// Install it outside the handlers that record the metrics its heuristics
// read, such as httpmetrics' Server.Wrap, so that the requests it sheds
// don't count in them, but inside CORS middleware, since its answers carry
// no CORS headers of their own. For browser clients, expose Grpc-Status
// and Grpc-Message for gRPC-Web and Retry-After for HTTP and Connect unary.
// Wrap answers before reading the request body.
func (th *Throttle) Wrap(next http.Handler) http.Handler {
	classify := th.cfg.Classify
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var req Request
		if classify != nil {
			req = classify(r)
		}
		if r.Method == http.MethodOptions {
			req.Priority = Critical
		}
		if th.Admit(req) {
			next.ServeHTTP(w, r)
			return
		}
		th.reject(w, r)
	})
}

// reject answers r, which the throttle shed, as Wrap describes.
func (th *Throttle) reject(w http.ResponseWriter, r *http.Request) {
	hints := th.hints.Load()
	i := rand.Uint32() % hintVariants
	h := w.Header()
	ct := r.Header["Content-Type"]
	var t string
	if len(ct) > 0 {
		t = ct[0]
	}
	media, _, _ := strings.Cut(t, ";")
	media = strings.TrimSpace(media)
	switch {
	case rpcType(media, "application/grpc-web") || rpcType(media, "application/grpc-web-text"):
		h["Content-Type"] = echoType(ct, t)
		h["Grpc-Status"] = statusUnavailable
		h["Grpc-Message"] = messageOverloaded
		w.WriteHeader(http.StatusOK)
	case rpcType(media, "application/grpc"):
		h["Content-Type"] = echoType(ct, t)
		h["Grpc-Status"] = statusUnavailable
		h["Grpc-Message"] = messageOverloaded
		h["Grpc-Retry-Pushback-Ms"] = hints.millis[i]
		w.WriteHeader(http.StatusOK)
	case hasPrefixFold(media, "application/connect+"):
		h["Content-Type"] = echoType(ct, t)
		w.WriteHeader(http.StatusOK)
		w.Write(connectEndStream)
	case r.Header["Connect-Protocol-Version"] != nil || r.Method == http.MethodGet && connectGet(r.URL.RawQuery):
		h["Content-Type"] = jsonType
		h["Retry-After"] = hints.seconds[i]
		w.WriteHeader(http.StatusServiceUnavailable)
		w.Write(connectUnaryBody)
	default:
		h["Content-Type"] = plainType
		h["Retry-After"] = hints.seconds[i]
		w.WriteHeader(http.StatusServiceUnavailable)
		w.Write(plainBody)
	}
}

// connectGet reports whether the query q has the parameter connect=v1 of
// the Connect protocol's GET requests.
func connectGet(q string) bool {
	for q != "" {
		var p string
		p, q, _ = strings.Cut(q, "&")
		if p == "connect=v1" {
			return true
		}
	}
	return false
}
