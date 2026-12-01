# Hosted Git publisher design

A Rust worker publishes structured CloudEvents over MQTT according to
[MESSAGE-FORMAT.md](../../../MESSAGE-FORMAT.md). The first release supports
GitHub, GitLab, Bitbucket Cloud, and Codeberg. It emits
`devevents.vcs.pushed` and the four `devevents.vcs.pullrequest.*` events.
All five event types work with scheduled API polling and the HTTP listener
disabled. Verified webhooks can request an earlier poll.

## Configuration and operation

One TOML file defines MQTT broker settings, the publish topic, the SQLite path,
optional HTTP listener settings, and a list of provider instances. Each
instance has a stable configuration key, a provider type, an API base URL,
an optional credential reference, a polling interval, and an explicit list of
repositories. Multiple providers and multiple instances of one provider can
run in one process. API tokens, MQTT credentials, and webhook secrets are
referenced by environment variable name. Each repository can override or
omit its published subject and suppress any optional pull request field.

The HTTP listener starts only when enabled. Webhook routes identify the
provider instance, verify requests using the provider's authentication
mechanism, and resolve the repository against the configured list before
queueing a refresh. The handler acknowledges accepted work promptly.
Scheduled polls continue independently of webhook delivery and recover work
after restarts. Work is serialized per repository, with repeated requests
coalesced and a follow-up refresh queued if a webhook arrives during a poll.

## Provider adapters and reconciliation

Each provider adapter handles API authentication, pagination, response
normalization, and webhook verification. The shared reconciler consumes
provider activity records and snapshots. It scopes internal repository
identity to the provider type, service instance, and canonical repository
identity. Configuration must reject duplicate subscriptions to the same
canonical repository on one service instance.

The first successful refresh seeds cursors and snapshots without publishing
historical activity. Later refreshes resume from persisted state. Adapters
use provider-supported ordering, pagination, and rate-limit guidance.
Overlapping reads and stable activity IDs handle repeated or delayed records
within the history the provider exposes. If a cursor falls outside available
history, the worker logs the gap and reconciles from available records and
current state. Failed or incomplete reads do not advance the affected cursor
or replace a complete snapshot.

### Pushes

Use native push activity for a repository when the adapter can read it with
the configured credentials. Deduplicate by provider activity identity and
emit one message per native push record, including a multi-ref record.
GitHub and GitLab have bounded or aggregated activity, so their records
determine the available granularity. Check Codeberg activity visibility and
record semantics before selecting native activity for that adapter. Bitbucket
Cloud can use its refs API for snapshot-based detection.

Where native activity is unavailable, compare complete branch and tag
snapshots and emit one push per observed ref change, including creation,
deletion, and target changes. A snapshot can collapse several pushes or miss a
change that reverses between polls. Select one detection strategy for a
repository and persist it. A transient request failure leaves the strategy
in place. If a configuration or capability change requires switching
strategies, establish a new baseline before emitting events in the new mode.

### Pull requests

Use reliable transition history where the adapter exposes it. Reconcile with
snapshots of pull request state and source head when history is incomplete.
Identify each pull request by its provider identity within the target
repository. Publish opened for creation or reopening, updated when the source
branch receives new commits, merged for a merge, and closed for an unmerged
close. Ignore metadata-only edits. A merge emits only the merged event for
that transition. Prefer native transition records when both sources describe
the same change. Track the applied state and source head so repeated
observations do not emit again and a later legitimate reopening or repeated
head transition can emit. Restore chronology where the provider exposes it.
Transient transitions may be invisible when the API exposes only snapshots.

## Event format and delivery

Use `sourcetype: service`, a source of `service/{provider}/{host}`, and the
repository URL as the default subject. Pull request subjects identify the
target repository. Push payloads are empty objects. Pull request payloads
contain only known, enabled contract fields. Optional fields are omitted
when unavailable or disabled. Set the envelope time when the worker creates
the event and keep it stable across retries.

For each successful reconciliation, SQLite atomically records processed
activity, ref or pull request state, cursor progress, and pending MQTT
messages. A separate publish loop sends the saved payload at QoS 1 and marks
it delivered after acknowledgement. MQTT failures leave the message queued
for retry with bounded backoff. A crash after acknowledgement and before the
SQLite update may redeliver the same event with the same CloudEvent ID.
Poll failures back off per repository, leaving other repositories eligible
to run. Webhook-triggered refreshes respect provider throttling.

## Rust construction guidelines

- Keep provider API models inside their adapters. Convert them into shared
  domain types at the adapter boundary. Use enums for provider names, pull
  request states, and event kinds, and validate TOML into typed settings at
  startup.
- Keep reconciliation logic independent of HTTP, SQLite, and MQTT. Give
  it normalized observations and prior state, and return the proposed
  state changes and events for the worker to commit together. Pass time
  explicitly where it affects decisions so tests can control it.
- Use typed errors where callers need to distinguish retryable, permanent,
  and configuration failures. Add repository and operation context at I/O
  boundaries. Propagate errors from external inputs and redact credentials
  from errors and logs.
- Bound concurrent refreshes across repositories. Apply timeouts to
  network calls, keep blocking SQLite work off async executor threads,
  and keep database transactions separate from network I/O. On shutdown,
  stop scheduling work and leave any undelivered messages in SQLite for
  the next run.
- Keep the public API small and introduce shared abstractions where they
  express behavior that multiple adapters actually use. Use safe Rust for
  worker code and commit the executable's Cargo lockfile.

## Tests and tooling

- Rust unit tests cover config parsing, adapter mappings, reconciliation,
  privacy options, and deduplication. Include a config test for the example
  TOML, plus cases for PR reopen, metadata edits, source head changes, merge
  versus close, repeated ref transitions, and incomplete API reads.
- End-to-end tests run the worker against simulated APIs for all four
  providers, a real MQTT broker, and a temporary SQLite database. Cover
  polling-only operation, multiple simultaneous providers, authenticated
  webhook-triggered refreshes, retries and restarts, and validation of
  published payloads against the existing JSON Schema.
- Run general lint hooks locally and in GitHub Actions with pre-commit.
  Include TOML syntax checking and `cargo fmt --check`. Run Clippy, Rust
  unit tests, and end-to-end tests explicitly in GitHub Actions. Preserve
  the existing schema and documentation checks.
- Reuse the existing commitlint configuration for the local commit-msg
  hook and GitHub Actions. CI checks the full pull request commit range
  and the commits introduced by pushes.
- Run semantic-release after successful CI on the default branch. Use
  Conventional Commits to determine versions and publish GitHub releases.
- Write a root `CLAUDE.md` during implementation. Document the crate layout,
  adapter and reconciliation boundaries, message contract, and exact local
  commands for formatting, linting, unit tests, end-to-end tests, and hook
  installation. Point to the example TOML and explain how to run the worker
  in polling-only mode. Verify the commands against the implemented tooling.
