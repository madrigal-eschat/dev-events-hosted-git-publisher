# Hosted Git publisher

This Rust worker polls GitHub, GitLab, Bitbucket Cloud and Codeberg repositories. It publishes observed pushes and pull-request opens, updates, closes and merges over MQTT. Multiple provider instances and repositories can share a worker. Each repository has its own poll schedule and reconciliation cursor. First observation establishes a baseline without publishing historical events.

## Code and contract

| Path | Responsibility |
| --- | --- |
| `src/main.rs`, `src/config.rs` | CLI, typed TOML and environment-based credentials |
| `src/providers/` | API transport, pagination, authentication and provider-specific observations |
| `src/worker.rs`, `src/webhooks.rs` | Poll scheduling, retry timing and authenticated HTTP wake-ups |
| `src/reconcile.rs`, `src/domain.rs` | Cursor and snapshot reconciliation, deduplication and normalized event types |
| `src/events.rs`, `src/store.rs`, `src/outbox.rs` | CloudEvent serialization, SQLite state and MQTT delivery |
| `tests/e2e.rs`, `tests/gitlab_e2e.rs` | Worker integration tests with simulated HTTP APIs and a real MQTT broker |
| `test/schema.test.js`, `src/contract_tests.rs` | Message schema and serialization tests |

[MESSAGE-FORMAT.md](MESSAGE-FORMAT.md) is the normative contract. It and the [JSON Schema](schemas/devevents.schema.json) come from [dev-events-mqtt at 2a476075978128e6038a15830ab4f2d4faffaff7](https://github.com/madrigal-eschat/dev-events-mqtt/tree/2a476075978128e6038a15830ab4f2d4faffaff7). Messages are structured CloudEvents 1.0 JSON. The event source identifies the provider and its hostname. By default, the subject is the canonical repository web URL.

The `mqtt.topic_prefix` setting routes each event to `<prefix>/<service-host>`.
The hostname comes from the canonical repository web URL. Existing configs
can still use `mqtt.topic` for an exact topic. Persisted outbox
rows retain their original destination when settings change.

The worker saves reconciled state and the serialized outbox together. It retains outbox entries until MQTT QoS 1 acknowledges them. Retries use the same bytes and event ID. Consumers can deduplicate using the CloudEvent source and ID. Keep the SQLite database across restarts to retain cursors and pending events.

## Run locally

Use stable Rust, Cargo and Mosquitto. Run commands from the repository root. Start a local Mosquitto broker in one terminal and the worker in another.

```sh
mosquitto -p 1883
```

```sh
cargo run --locked -- --config config.example.toml
```

The [example config](config.example.toml) polls the public `github/rest-api-description` repository every five minutes, connects to the local broker and stores state in `publisher.sqlite3`. HTTP is off, so polling starts without an HTTP listener or webhook secret. Use Ctrl+C to stop the worker. For a GitHub repository that has moved, update `path` to its current canonical owner and repository name.

Use a unique `providers.key` per API instance and add each repository under that instance. The supported kinds are `github`, `gitlab`, `bitbucket` and `codeberg`. Configure the API root for the specific hosting instance. The worker resolves repository IDs at startup and reports a configuration error for aliases that select the same canonical repository twice on an instance.

Put provider tokens, webhook secrets and MQTT credentials in environment variables. The TOML settings `token_env`, `webhook_secret_env`, `username_env` and `password_env` name those variables. Choose credentials with read access to the subscribed repositories and endpoints. The worker connects to MQTT over TCP. Restrict access to the broker, topic and database, especially for private repositories. To control event metadata per repository, use `subject` for a replacement URL, `omit_subject = true` to omit it, and `omit_pr_fields` to remove any of `source_repo`, `source_branch`, `target_repo` and `target_branch`.

## Webhooks

Set `http.enabled = true`, choose `http.bind` and set `webhook_secret_env` for each instance that accepts webhook deliveries. Set the provider delivery URL to `POST /webhooks/{instance}` using the configured instance key. Put a TLS terminator in front of the listener for delivery over HTTPS.

| Provider | Verification |
| --- | --- |
| GitHub | `X-Hub-Signature-256`, HMAC-SHA256 with a `sha256=` prefix |
| GitLab | Shared value in `X-Gitlab-Token` |
| Bitbucket Cloud | `X-Hub-Signature`, HMAC-SHA256 with a `sha256=` prefix |
| Codeberg | `X-Forgejo-Signature`, bare hexadecimal HMAC-SHA256 |

Authenticated push, tag and pull-request webhook deliveries are matched to a subscribed repository by provider ID and queue an early poll. Requests coalesce while a poll is pending and honor provider retry deadlines. The subsequent API observations determine the events.

| Status | Meaning |
| --- | --- |
| 202 | Refresh queued or already pending |
| 204 | Authenticated event type with no refresh |
| 400 | Malformed authenticated payload |
| 401 | Missing or invalid credentials |
| 404 | Unknown instance or unsubscribed repository |
| 413 | Request body exceeds 2 MiB |
| 503 | Repository worker unavailable |

## Polling limits

Native activity is limited to the records the hosting API retains and returns to the configured account. GitHub uses repository activity and pull-request data, including supported timeline transitions. GitLab uses project events where the API exposes them and falls back to complete branch and tag snapshots for a documented capability restriction. Bitbucket Cloud uses ref and pull-request snapshots. Its pull-request activity does not provide reliable event IDs and action distinctions. Snapshot polling observes state at the time of each successful read. Intermediate pushes or lifecycle transitions can disappear between reads. Incomplete paginated reads preserve the prior state for the affected stream.

The worker backs off after transient API errors and honors `Retry-After` or supported provider reset headers. Webhooks follow the same retry schedule. Choose intervals and concurrency within the API limits of your instance and credentials. See the provider documentation for [GitHub](https://docs.github.com/en/rest/using-the-rest-api/rate-limits-for-the-rest-api), [GitLab](https://docs.gitlab.com/security/rate_limits/), [Bitbucket Cloud](https://support.atlassian.com/bitbucket-cloud/docs/api-request-limits/) and [Forgejo API usage](https://forgejo.org/docs/latest/user/api/usage/).

### Codeberg activity visibility

Anonymous and ordinary authenticated polling uses complete branch and tag snapshots. Forgejo's activity query filters records based on the visibility of the account that performed the action in [action.go](https://codeberg.org/forgejo/forgejo/src/branch/forgejo/models/activities/action.go), so a successful repository feed response can omit another account's actions. The worker checks the authenticated account's own `is_admin` flag with `GET /api/v1/user` (`userGetCurrent`) before using native activity. Ordinary tokens or anonymous access suffice for the snapshot strategy. Use credentials with the minimum repository access required.

Public Codeberg API probes inspected [the deployed Swagger](https://codeberg.org/swagger.v1.json), the repository activity feed (`repoListActivityFeeds`), PR listings and the issue timeline (`issueGetCommentsAndTimeline`). The feed provides per-action IDs. Native push reconciliation deduplicates each visible ref action by ID. Forgejo exposes no transaction ID to group several ref actions from one push. The adapter uses supported close, reopen and merge timeline events and detects head changes from PR snapshots. Private repository behavior was exercised with simulated APIs.

## Development checks

Install Node.js 26.13, Python with `pre-commit`, stable Rust with rustfmt and Clippy, and Mosquitto on `PATH`. The integration tests start their own Mosquitto instances.

```sh
npm ci
pre-commit install --hook-type pre-commit --hook-type commit-msg
pre-commit run --all-files
cargo fmt --all -- --check
cargo clippy --locked --all-targets -- -D warnings
cargo test --locked --lib --bins
cargo test --locked --test e2e --test gitlab_e2e
npm test
```

Commit messages use Conventional Commits. CI lints the complete PR or push range. When CI enumerates initial history, the original repository root `785b9c47805231eeeec6439afe648dbf27761c10` is exempt because it predates this policy. Each newly introduced commit is subject to linting. After all checks pass on a push to the default branch, semantic-release uses Conventional Commits to tag and publish a GitHub release.

## Container image

The [Dockerfile](Dockerfile) builds the worker in `rust:<version>-slim-trixie` and copies the binary into a pinned `debian:trixie-<date>-slim` runtime image with CA certificates. The process runs as UID 10001, reads `/etc/dev-events/config.toml` and writes state to the `/data` volume. Bump the pinned Rust and Debian tags by hand, using exact version tags.

The `docker-build` CI job builds the image on every pull request and push without publishing, and the `release` job waits for it. The `docker-publish` job runs only after `release` publishes a version. The `@semantic-release/exec` plugin writes `version=<X.Y.Z>` to `$GITHUB_OUTPUT` from its `successCmd`, which is the job output that gates publishing. A release created with `GITHUB_TOKEN` cannot trigger another workflow, so publishing happens in the same workflow run. The job checks out the `vX.Y.Z` tag, builds `linux/amd64` and `linux/arm64`, and pushes `ghcr.io/madrigal-eschat/dev-events-hosted-git-publisher` with the tags `X.Y.Z`, `X.Y` and `latest`.

The release version comes from semantic-release and the Git tag, and is passed to the image as the `VERSION` build argument for the OCI version label. The `version` fields in `Cargo.toml` and `package.json` are not updated by releases.
