// Copyright 2026 Chris Molozian, and Notch Authors.
// SPDX-License-Identifier: Apache-2.0

package otlp

import (
	"errors"
	"fmt"
	"net/http"
	"strconv"
	"time"
)

// ErrShutdown is the error of Export, Shutdown and Run after Shutdown.
var ErrShutdown = errors.New("notch: otlp: exporter shut down")

// ErrRunning is the error of Run while another Run of the same Exporter
// runs.
var ErrRunning = errors.New("notch: otlp: exporter already running")

// ErrRequestTooLarge is wrapped by the error of an export whose request
// exceeds Config.MaxRequestSize. The error gives the limit, not the
// full size, since encoding may stop before the request is complete.
var ErrRequestTooLarge = errors.New("notch: otlp: request too large")

// A StatusError is an export the endpoint answered with a status other
// than 2xx.
type StatusError struct {
	// StatusCode is the status code of the response.
	StatusCode int
	// Message is the message of the google.rpc.Status in the response,
	// or else the start of the response.
	Message string
	// RetryAfter is the delay in the Retry-After header, or 0.
	RetryAfter time.Duration
}

// Error returns the status code and its text, with the message if any.
func (e *StatusError) Error() string {
	s := "notch: otlp: " + strconv.Itoa(e.StatusCode) + " " + http.StatusText(e.StatusCode)
	if e.Message != "" {
		s += ": " + e.Message
	}
	return s
}

// A RetryError is an export whose request was sent more than once. Err is
// the error of the last attempt, or of the one before if the deadline cut
// the last one short.
type RetryError struct {
	Attempts int
	Err      error
}

// Error returns the error of the last attempt with the number of attempts.
func (e *RetryError) Error() string {
	if e.Err == nil {
		return fmt.Sprintf("notch: otlp: export failed (%d attempts)", e.Attempts)
	}
	return e.Err.Error() + " (" + strconv.Itoa(e.Attempts) + " attempts)"
}

// Unwrap returns Err.
func (e *RetryError) Unwrap() error {
	return e.Err
}

// A PartialSuccessError is an export the endpoint accepted, but with some
// data points rejected (Rejected > 0). Non-rejection warnings (Rejected == 0
// with a message) are delivered to Config.OnWarning rather than returned as
// an error. It mustn't be retried.
type PartialSuccessError struct {
	Rejected int64
	Message  string
}

// Error returns the number of rejected data points and the message, or
// the warning if none was rejected.
func (e *PartialSuccessError) Error() string {
	if e.Rejected == 0 {
		return "notch: otlp: warning: " + e.Message
	}
	return fmt.Sprintf("notch: otlp: %d data points rejected: %s", e.Rejected, e.Message)
}
