# 0036. The log is safe to read

Planning decisions: issue #53 (the service on the VilnaCRM clusters). Takes over ADR 0020 of the Rust service template ("Safe logs that explain a failure"), which records the owner decision of 2026-12-28: no sensitive information is ever logged, and every service writes error logs that let a person debug a failure.

## Context

The clusters copy the log of every pod to a store that many people and agents read, and keep it longer than a request. This service kept values of events, headers and passwords out of its log by hand, statement by statement. Nothing stopped a new statement, an error chain of a client library or a text of a client from bringing them back, and the path of a request was logged as the client sent it.

## Decision

- **One format.** `JsonLines` writes each line: the service, the release, the environment and the request id on the top level, the values of listed fields only, and every text scrubbed. A field that is on no list is written as `[REDACTED]`. The lists are in `crates/service/src/telemetry/fields.rs`: one that is the same in every service and one of this service.
- **The scrubber is the last net.** It replaces credentials, e-mail addresses, phone numbers, query strings, headers with credentials, tokens and the values that a decoder repeats, and it cuts an address of the internet to its network.
- **No words of a client.** The path of a request is not logged; its route template is. A method outside the HTTP standard is `_OTHER`. The exported spans follow the same rule: a request id that looks like a token is scrubbed in them too, and the `tracestate` header is not read.
- **A panic** is one line with its location. Its text is written when the source fixes it, not when it holds a value.
- **`debug` and `trace` are refused outside `APP_ENV=dev`**, with exit status 2, because they print what a request holds.
- **`DEPLOYMENT_ENVIRONMENT`** names the cluster in every line. Both clusters run with `APP_ENV=prod`, so that value cannot tell them apart.
- **A test with markers.** `crates/service/tests/integration/log_leaks.rs` runs the real binary without its dependencies, sends it requests that hold secrets and personal data, and fails when one of them is in the log, or when the log no longer names the cause of the outage.

Two parts of the template are left out. They need protected files, which a maintainer changes:

- **The crate `shared-logging`.** The architecture gate knows a fixed list of layers, so the code lives in the module `telemetry` of the composition root. `Sensitive<T>`, `DependencyFailure` and `log_failure!` belong to that crate. A failed dependency is logged here with the fields `operation`, `reason` and `error` that the service already had.
- **The gate `cargo xtask log-policy`**, which reads the source for unsafe statements. Until it exists, the field lists, the scrubber and the marker test do its work when the service runs.

## Consequences

A new field needs a line in the list, which a reviewer sees; without it the value is lost, not leaked. A deployment with `LOG_LEVEL=debug` and `APP_ENV=test` or `prod` no longer starts. `release` is the version of the binary, so two images of one version look alike there; the pod name tells them apart. A reader of the log who used `url.path` uses `http.route` and the request id.

The scrubber knows patterns. It cannot recognise the name of a person or a phone number without a country code, so the field lists and the fixed messages carry that part. It reads the first 4,000 characters of a text only and drops the rest.

## Alternatives rejected

- **Scrubbing in the log collector only.** The text has left the process by then.
- **Waiting for the protected files.** The first release would run in test with the old log.
- **Removing error chains.** The log would then hide the cause of an outage.
