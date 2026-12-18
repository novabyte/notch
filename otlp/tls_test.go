// Copyright 2026 Chris Molozian, and Notch Authors.
// SPDX-License-Identifier: Apache-2.0

package otlp

import (
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"io"
	"log"
	"math/big"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/novabyte/notch"
)

// tlsFiles holds the paths of PEM files for the TLS tests: the server's
// certificate, a client certificate and its key, and a file that's no PEM.
type tlsFiles struct {
	server, clientCert, clientKey, garbage string
}

// newTLSReceiver returns a receiver behind a TLS server that requires a
// client certificate, a function that returns the common names of the
// client certificates it saw, its URL, and the files of tlsFiles.
func newTLSReceiver(t *testing.T) (*receiver, func() []string, string, tlsFiles) {
	t.Helper()
	rc := &receiver{ctype: protobufContentType}
	var mu sync.Mutex
	var names []string
	srv := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		names = append(names, r.TLS.PeerCertificates[0].Subject.CommonName)
		mu.Unlock()
		rc.ServeHTTP(w, r)
	}))
	srv.TLS = &tls.Config{ClientAuth: tls.RequireAnyClientCert}
	srv.Config.ErrorLog = log.New(io.Discard, "", 0)
	srv.StartTLS()
	t.Cleanup(srv.Close)

	dir := t.TempDir()
	write := func(name string, blocks ...*pem.Block) string {
		var b []byte
		for _, block := range blocks {
			b = append(b, pem.EncodeToMemory(block)...)
		}
		path := filepath.Join(dir, name)
		if err := os.WriteFile(path, b, 0o600); err != nil {
			t.Fatal(err)
		}
		return path
	}
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	tmpl := &x509.Certificate{
		SerialNumber: big.NewInt(1),
		Subject:      pkix.Name{CommonName: "notch-test"},
		NotBefore:    time.Now().Add(-time.Hour),
		NotAfter:     time.Now().Add(time.Hour),
		ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth},
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &key.PublicKey, key)
	if err != nil {
		t.Fatal(err)
	}
	keyDER, err := x509.MarshalECPrivateKey(key)
	if err != nil {
		t.Fatal(err)
	}
	files := tlsFiles{
		server:     write("server.pem", &pem.Block{Type: "CERTIFICATE", Bytes: srv.Certificate().Raw}),
		clientCert: write("client.pem", &pem.Block{Type: "CERTIFICATE", Bytes: der}),
		clientKey:  write("client-key.pem", &pem.Block{Type: "EC PRIVATE KEY", Bytes: keyDER}),
		garbage:    filepath.Join(dir, "garbage.pem"),
	}
	if err := os.WriteFile(files.garbage, []byte("not PEM\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	seen := func() []string {
		mu.Lock()
		defer mu.Unlock()
		return slices.Clone(names)
	}
	return rc, seen, srv.URL + "/v1/metrics", files
}

// TestTLSEnv checks that the exporter trusts the certificate of
// OTEL_EXPORTER_OTLP_CERTIFICATE and presents the client certificate of
// OTEL_EXPORTER_OTLP_CLIENT_CERTIFICATE and _CLIENT_KEY, with the variables
// for metrics first.
func TestTLSEnv(t *testing.T) {
	r := notch.NewRegistry()
	notch.Must(r.Scope().Counter("c_total", "")).Inc()
	rc, seen, url, files := newTLSReceiver(t)

	for _, env := range []map[string]string{
		{
			"OTEL_EXPORTER_OTLP_CERTIFICATE":        files.server,
			"OTEL_EXPORTER_OTLP_CLIENT_CERTIFICATE": files.clientCert,
			"OTEL_EXPORTER_OTLP_CLIENT_KEY":         files.clientKey,
		},
		{
			"OTEL_EXPORTER_OTLP_METRICS_CERTIFICATE":        files.server,
			"OTEL_EXPORTER_OTLP_CERTIFICATE":                files.garbage,
			"OTEL_EXPORTER_OTLP_METRICS_CLIENT_CERTIFICATE": files.clientCert,
			"OTEL_EXPORTER_OTLP_CLIENT_CERTIFICATE":         files.garbage,
			"OTEL_EXPORTER_OTLP_METRICS_CLIENT_KEY":         files.clientKey,
			"OTEL_EXPORTER_OTLP_CLIENT_KEY":                 files.garbage,
		},
	} {
		env["OTEL_EXPORTER_OTLP_METRICS_ENDPOINT"] = url
		e, err := newExporter(r, Config{}, envOf(t, env))
		if err != nil {
			t.Fatal(err)
		}
		if err := e.Export(t.Context()); err != nil {
			t.Fatalf("%v: %v", env, err)
		}
	}
	if n := rc.count(); n != 2 {
		t.Errorf("%d requests, want 2", n)
	}
	if names := seen(); !slices.Equal(names, []string{"notch-test", "notch-test"}) {
		t.Errorf("client certificates %q", names)
	}

	// Without the server's certificate, the exporter doesn't trust it, and
	// without a client certificate, the server rejects it. With TLS 1.3,
	// the client may write its request before it reads the server's alert,
	// and lose the connection instead, so whether it retries isn't checked
	// (see TestTransient).
	for _, env := range []map[string]string{
		{"OTEL_EXPORTER_OTLP_CLIENT_CERTIFICATE": files.clientCert, "OTEL_EXPORTER_OTLP_CLIENT_KEY": files.clientKey},
		{"OTEL_EXPORTER_OTLP_CERTIFICATE": files.server},
	} {
		env["OTEL_EXPORTER_OTLP_METRICS_ENDPOINT"] = url
		e, err := newExporter(r, Config{Timeout: time.Second}, envOf(t, env))
		if err != nil {
			t.Fatal(err)
		}
		if err := e.Export(t.Context()); err == nil {
			t.Errorf("%v: export succeeded", env)
		}
	}
}

// TestTLSEnvEndpoint checks that the certificates of the environment
// configure the client for Config.Endpoint only with Config.EnvCredentials,
// and are ignored with a warning without it.
func TestTLSEnvEndpoint(t *testing.T) {
	r := notch.NewRegistry()
	notch.Must(r.Scope().Counter("c_total", "")).Inc()
	rc, seen, url, files := newTLSReceiver(t)
	env := map[string]string{
		"OTEL_EXPORTER_OTLP_CERTIFICATE":        files.server,
		"OTEL_EXPORTER_OTLP_CLIENT_CERTIFICATE": files.clientCert,
		"OTEL_EXPORTER_OTLP_CLIENT_KEY":         files.clientKey,
	}
	var warnings []string
	e, err := newExporter(r, Config{Endpoint: url, Timeout: time.Second}, warnEnv(env, &warnings))
	if err != nil {
		t.Fatal(err)
	}
	if e.transport != nil || e.client.Transport != nil {
		t.Error("without EnvCredentials, the exporter's client has a transport of its own")
	}
	if want := []string{"notch: ignoring OTEL_EXPORTER_OTLP_CERTIFICATE, OTEL_EXPORTER_OTLP_CLIENT_CERTIFICATE and OTEL_EXPORTER_OTLP_CLIENT_KEY, since Config.Endpoint is set without Config.EnvCredentials"}; !slices.Equal(warnings, want) {
		t.Errorf("warnings %q, want %q", warnings, want)
	}
	if err := e.Export(t.Context()); err == nil {
		t.Error("without EnvCredentials, the export succeeded")
	}
	e, err = newExporter(r, Config{Endpoint: url, EnvCredentials: true}, envOf(t, env))
	if err != nil {
		t.Fatal(err)
	}
	if err := e.Export(t.Context()); err != nil {
		t.Fatal(err)
	}
	if n := rc.count(); n != 1 {
		t.Errorf("%d requests, want 1", n)
	}
	if names := seen(); !slices.Equal(names, []string{"notch-test"}) {
		t.Errorf("client certificates %q", names)
	}
}

// TestTLSEnvWarnings checks that invalid certificate variables are ignored
// with a warning each.
func TestTLSEnvWarnings(t *testing.T) {
	_, _, _, files := newTLSReceiver(t)
	missing := filepath.Join(t.TempDir(), "missing.pem")
	for _, tc := range []struct {
		name     string
		env      map[string]string
		warnings []string
		roots    bool
		certs    int
	}{
		{
			name:     "missing file",
			env:      map[string]string{"OTEL_EXPORTER_OTLP_CERTIFICATE": missing},
			warnings: []string{"notch: ignoring OTEL_EXPORTER_OTLP_CERTIFICATE=" + strconv.Quote(missing) + ", open "},
		},
		{
			name:     "no PEM",
			env:      map[string]string{"OTEL_EXPORTER_OTLP_METRICS_CERTIFICATE": files.garbage, "OTEL_EXPORTER_OTLP_CERTIFICATE": files.server},
			warnings: []string{"notch: ignoring OTEL_EXPORTER_OTLP_METRICS_CERTIFICATE=" + strconv.Quote(files.garbage) + ", want a file of PEM certificates"},
			roots:    true,
		},
		{
			name:     "client certificate without its key",
			env:      map[string]string{"OTEL_EXPORTER_OTLP_CLIENT_CERTIFICATE": files.clientCert},
			warnings: []string{"notch: ignoring OTEL_EXPORTER_OTLP_CLIENT_CERTIFICATE=" + strconv.Quote(files.clientCert) + ", which needs a client key"},
		},
		{
			name:     "client key without its certificate",
			env:      map[string]string{"OTEL_EXPORTER_OTLP_METRICS_CLIENT_KEY": files.clientKey, "OTEL_EXPORTER_OTLP_CERTIFICATE": files.server},
			warnings: []string{"notch: ignoring OTEL_EXPORTER_OTLP_METRICS_CLIENT_KEY=" + strconv.Quote(files.clientKey) + ", which needs a client certificate"},
			roots:    true,
		},
		{
			name: "key that isn't one",
			env:  map[string]string{"OTEL_EXPORTER_OTLP_CLIENT_CERTIFICATE": files.clientCert, "OTEL_EXPORTER_OTLP_CLIENT_KEY": files.server},
			warnings: []string{
				"notch: ignoring OTEL_EXPORTER_OTLP_CLIENT_CERTIFICATE=" + strconv.Quote(files.clientCert) + " and OTEL_EXPORTER_OTLP_CLIENT_KEY=" + strconv.Quote(files.server) + ", tls: ",
			},
		},
		{
			name:  "trimmed client certificate",
			env:   map[string]string{"OTEL_EXPORTER_OTLP_CLIENT_CERTIFICATE": " " + files.clientCert + " ", "OTEL_EXPORTER_OTLP_CLIENT_KEY": files.clientKey},
			certs: 1,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var warnings []string
			s, err := resolve(Config{}, warnEnv(tc.env, &warnings))
			if err != nil {
				t.Fatal(err)
			}
			if len(warnings) != len(tc.warnings) {
				t.Fatalf("%v: warnings %q, want %q", tc.env, warnings, tc.warnings)
			}
			for i, w := range warnings {
				if !strings.HasPrefix(w, tc.warnings[i]) {
					t.Errorf("%v: warning %q, want it to start with %q", tc.env, w, tc.warnings[i])
				}
				if strings.Contains(w, "PRIVATE KEY") {
					t.Errorf("%v: warning %q shows the key", tc.env, w)
				}
			}
			switch {
			case !tc.roots && tc.certs == 0:
				if s.tls != nil {
					t.Errorf("%v: TLS configuration %+v, want none", tc.env, s.tls)
				}
			case s.tls == nil || (s.tls.RootCAs != nil) != tc.roots || len(s.tls.Certificates) != tc.certs:
				t.Errorf("%v: TLS configuration %+v, want roots %v and %d certificates", tc.env, s.tls, tc.roots, tc.certs)
			}
		})
	}
}

// TestTLSTransport checks that if a program replaced http.DefaultTransport
// with another kind of round tripper, the transport of the exporter's own
// client has the settings of the original, with the TLS configuration of
// the environment.
func TestTLSTransport(t *testing.T) {
	pool := x509.NewCertPool()
	def := http.DefaultTransport.(*http.Transport)
	tr := tlsTransport(&tls.Config{RootCAs: pool}, &heldTransport{})
	if tr.TLSClientConfig == nil || tr.TLSClientConfig.RootCAs != pool || tr.Proxy == nil || tr.DialContext == nil || !tr.ForceAttemptHTTP2 || tr.MaxIdleConns != def.MaxIdleConns ||
		tr.IdleConnTimeout != def.IdleConnTimeout || tr.TLSHandshakeTimeout != def.TLSHandshakeTimeout || tr.ExpectContinueTimeout != def.ExpectContinueTimeout {
		t.Errorf("transport %+v", tr)
	}
}

// TestTLSTransportClone checks that the TLS configuration of a clone of
// http.DefaultTransport, which a program may have set, keeps what the
// environment doesn't set, and gets only what it does, without changing
// the original's.
func TestTLSTransportClone(t *testing.T) {
	programRoots, envRoots := x509.NewCertPool(), x509.NewCertPool()
	cert := tls.Certificate{Certificate: [][]byte{{1}}}
	getCert := func(*tls.CertificateRequestInfo) (*tls.Certificate, error) { return &cert, nil }
	base := &http.Transport{TLSClientConfig: &tls.Config{RootCAs: programRoots, ServerName: "collector", MinVersion: tls.VersionTLS13, GetClientCertificate: getCert}}
	for _, tc := range []struct {
		env   *tls.Config
		roots *x509.CertPool
		certs int
	}{
		{&tls.Config{RootCAs: envRoots}, envRoots, 0},
		{&tls.Config{Certificates: []tls.Certificate{cert}}, programRoots, 1},
	} {
		c := tlsTransport(tc.env, base).TLSClientConfig
		if c == base.TLSClientConfig || c.RootCAs != tc.roots || c.ServerName != "collector" || c.MinVersion != tls.VersionTLS13 ||
			len(c.Certificates) != tc.certs || (c.GetClientCertificate == nil) != (tc.certs > 0) {
			t.Errorf("TLS configuration %+v", c)
		}
	}
	if c := base.TLSClientConfig; c.RootCAs != programRoots || c.Certificates != nil || c.GetClientCertificate == nil {
		t.Errorf("the base's TLS configuration changed: %+v", c)
	}
}
