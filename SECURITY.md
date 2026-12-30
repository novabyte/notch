# Security of Notch

Notch is a Go metrics library built on the standard library. Releases before `v1.0.0` have no long-term support line, and the `x/overload` package and OpenMetrics 2.0 output are experimental.

## Report a vulnerability

Use **Security → Report a vulnerability** on GitHub for `novabyte/notch`. Report privately, not in a public issue, pull request or discussion. Include the module version or commit, Go version and OS, the affected package, sanitized configuration, expected and observed behavior, impact and a minimal reproduction using synthetic data. Do not send real credentials, endpoints, personal data or production scrape payloads.

## Security considerations

- **Protect `/metrics`.** Restrict network access to `Registry.Handler`: scrapes can expose process, Go runtime, cgroup, build, SQL pool and application details. Use `notch.WithMaxRequestsInFlight` to bound concurrent scrapes and keep `OnCollect` callbacks short and context-aware.
- **Bound untrusted labels.** Never pass unbounded untrusted input (such as raw URL paths or user IDs) as label values. Keep the default per-family series cap (`2,000`) or set a lower limit with `WithDefaultMaxSeries` / `WithMaxSeries`, and avoid `0` (unlimited) on caller-influenced labels. The series cap limits series count, not total label byte length.
- **Protect OTLP credentials.** Use `https://` endpoints in production. `otlp.Exporter` redacts URL passwords and query values from errors, and disables HTTP redirects by default so authorization headers are not forwarded to another host. If you supply a custom `Config.Client`, configure its `CheckRedirect` and TLS settings accordingly.
- **Authenticate overload keys (`x/overload`).** When configuring fair shares in the experimental `x/overload` package, classify requests using a trusted, authenticated client identity rather than spoofable headers.
