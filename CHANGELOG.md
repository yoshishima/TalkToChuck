# Changelog

Notable changes to this fork are summarized below. For the complete history,
see the repository's commits and tags.

## 1.7.13 — 2026-12-23

- Snapshot order dictionaries before async requests and reject composite
  entries that would lose their order relationships.
- Preserve OCO settings and Decimal quantities in generated orders. Limit
  Decimal price expansion and reject malformed legs or debit and credit
  spreads missing both a price and a price link.
- Keep token writes at their original path, validate refreshed credentials,
  support single-argument token writers and finish pending writes on shutdown.
- Retain acknowledged subscription changes across disconnects, validate
  stream replies and enforce buffer limits even when a consumer is waiting.
- Keep other services responsive when handlers reach capacity, release all
  slots for shared futures and distinguish separate callable instances.
- Redact account hashes, handle JSON limits during diagnostic logging and
  guard the quick-start login against repeated execution in child processes.
- Raise the minimum versions of Authlib to 1.10.0 and HTTPX2 to 2.18.2.

## 1.7.12 — 2026-12-11

- Snapshot queued orders, support withdrawal before transmission and preserve
  in-flight results. Pace HTTPX2 mutations after authentication. Drain order
  workers before closing sessions and support client context managers.
- Share failed token refreshes among waiting requests, reject async writer
  re-entry, and add optional refresh cooldown and storage timeouts.
- Bound streaming commands and cleanup, reject mixed-frame overflow before
  acknowledging requests, and yield during receive and dispatch bursts.
- Reserve handler capacity for account and admin events. Stream diagnostics
  and synchronous client preference lookups now run off the loop by default.
- Validate browser callback timeouts, bypass proxies on loopback probes and
  close sessions in command-line tools and the streaming example.

## 1.7.11 — 2026-12-10

- Log stream notifications other than heartbeats at WARNING when they are
  received, so a notice that precedes a disconnect is not lost, and add
  `add_admin_handler()` for `ADMIN` notifications.

## 1.7.10 — 2026-12-07

- Raise the minimum Authlib version to 1.9.11 and HTTPX2 to 2.18.1.

## 1.7.9 — 2026-11-21

- Share eligible token-refresh failures across overlapping requests and isolate
  paced synchronous order workers from the asyncio default executor.
- Give waiting stream consumers time to run during subscription acknowledgments
  and copy nested book updates in a single cooperative traversal.
- Apply backpressure to the streaming example's output queue and print off the
  event loop.
- Limit HTTP response body capture in bug reports to 32 KiB by default.

## 1.7.7 — 2026-11-12

- Refresh the README and update links to this repository.
- Use a more precise clock for order request pacing.
- Detach streaming parse errors from the active reader.
- Prevent requests from an old streaming connection from being sent on its
  replacement, and serialize concurrent logins to avoid leaking sockets.

## 1.7.6 — 2026-11-11

- Add streaming VIEW operations, batched requests, subscription tracking, and
  support for restoring subscriptions.
- Validate and split stream symbol requests, normalize field identifiers and
  disconnect errors, and improve streaming recovery and message handling.
- Add opt-in background token refresh and controlled use of valid tokens after
  a refresh failure.
- Support nonblocking order calls with synchronous clients, opt-in order error
  handling and pacing, and bounded polling for recent orders.
- Validate string order price precision and document how to reconcile uncertain
  order outcomes.
- Increase the minimum Authlib version and improve market-data debug logging.

## 1.7.5 — 2026-11-09

- Add opt-in retries for transient failures on idempotent GET requests.
- Add options for shared streaming messages and sequential handlers, and expose
  handler failures through a callback.
- Improve token persistence, callback server error reporting, and log redaction.
- Begin adding public API type annotations and include the typing marker.
- Correct API and streaming documentation and strengthen dependency checks.

## 1.7.4 — 2026-11-05

- Harden authentication, logging, streaming, and order workflows.
- Raise minimum dependency versions.

## 1.7.3 — 2026-10-16

- Harden token refresh and sensitive-data handling.
- Improve callback server startup on macOS and fix test and documentation
  builds.

## 1.7.2 — 2026-09-28

- Improve order price handling with Decimal support and strengthen order
  validation.
- Add stream buffer limits and improve stream shutdown and handler handling.
- Improve logging redaction and support asynchronous token writes.

Earlier releases and the original project's history are available in the
[repository history](https://github.com/yoshishima/TalkToChuck/commits/main/)
and [upstream repository](https://github.com/alexgolec/schwab-py).
