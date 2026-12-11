# Hosted Git publisher

The publisher polls GitHub, GitLab, Bitbucket Cloud, and Codeberg for pushes and pull request changes. It publishes structured CloudEvents over MQTT at QoS 1 and uses SQLite to retain polling state and pending messages across restarts. Webhooks can trigger an earlier poll.

## Install and run

You need a current stable Rust toolchain with Cargo, a C compiler and linker for the bundled SQLite build, and access to an MQTT broker. For a local test, install Mosquitto with your package manager.

From the repository checkout, install the worker and prepare a configuration file:

```sh
cargo install --locked --path .
mkdir -p ~/.config/dev-events
cp config.example.toml ~/.config/dev-events/hosted-git-publisher.toml
```

Without `--config`, the worker reads `$XDG_CONFIG_HOME/dev-events/hosted-git-publisher.toml`, or `~/.config/dev-events/hosted-git-publisher.toml` when `XDG_CONFIG_HOME` is unset. Pass `--config PATH` to use another file. A relative `database` path resolves against the working directory, not the configuration file.

Ensure Cargo's binary directory, usually `$HOME/.cargo/bin`, is on your `PATH`. Start a local broker in one terminal and subscribe in another:

```sh
mosquitto -p 1883
```

```sh
mosquitto_sub -h 127.0.0.1 -p 1883 -t 'dev-events/#' -q 1
```

Run the worker:

```sh
dev-events-hosted-git-publisher
```

The [example configuration](config.example.toml) polls a public GitHub repository every five minutes and keeps the HTTP listener off. The first successful poll records a baseline without publishing historical events. To see an event on demand, configure a repository you control, let its first poll finish, then push a commit or open a pull request. Stop the worker with Ctrl+C.

## Run with Docker

Every release publishes a multi-architecture image (`linux/amd64` and `linux/arm64`) to the GitHub Container Registry:

```sh
docker pull ghcr.io/madrigal-eschat/dev-events-hosted-git-publisher:latest
```

The image holds only the worker binary and CA certificates. It contains no configuration or secrets. The process runs as the non-root user `publisher` (UID 10001) and reads its configuration from `/etc/dev-events/config.toml`. Mount your file there, read-only. SQLite state lives in the `/data` volume, so keep that volume across restarts to retain cursors and pending events.

In the mounted configuration, set `database = "/data/publisher.sqlite3"`. Point `mqtt.host` at your broker. To accept webhooks, set `http.enabled = true` and `http.bind = "0.0.0.0:8080"`, because a listener on `127.0.0.1` inside the container is unreachable from outside it. The image exposes port 8080.

```sh
docker run -d --name hosted-git-publisher \
  -v "$PWD/publisher.toml:/etc/dev-events/config.toml:ro" \
  -v hosted-git-publisher-data:/data \
  -p 8080:8080 \
  -e DEVEVENTS_GITHUB_TOKEN \
  -e DEVEVENTS_GITHUB_WEBHOOK_SECRET \
  ghcr.io/madrigal-eschat/dev-events-hosted-git-publisher:latest
```

Secrets come from environment variables only. The configuration names each variable with `token_env`, `webhook_secret_env`, `username_env` or `password_env`. Pass them with `-e NAME` (which copies the value from your shell), `--env-file`, or the `environment` key in Compose. Omit `-p 8080:8080` if HTTP is off.

A Compose file that runs the worker next to Mosquitto:

```yaml
services:
  mosquitto:
    image: eclipse-mosquitto:2.0.22
    volumes:
      - ./mosquitto.conf:/mosquitto/config/mosquitto.conf:ro
  publisher:
    image: ghcr.io/madrigal-eschat/dev-events-hosted-git-publisher:latest
    depends_on:
      - mosquitto
    restart: unless-stopped
    ports:
      - "8080:8080"
    environment:
      DEVEVENTS_GITHUB_TOKEN:
      DEVEVENTS_GITHUB_WEBHOOK_SECRET:
    volumes:
      - ./publisher.toml:/etc/dev-events/config.toml:ro
      - publisher-data:/data
volumes:
  publisher-data:
```

Set `mqtt.host = "mosquitto"` in `publisher.toml`. The `mosquitto.conf` file needs a listener, for example `listener 1883` and `allow_anonymous true` for a private network. Add authentication and TLS termination for anything exposed beyond a trusted network.

Each release is tagged `X.Y.Z`, `X.Y` and `latest`. Pin `X.Y.Z` for fully reproducible deployments. Use `X.Y` for patch updates only. Use `latest` to follow every release, including major ones. Replace `latest` in the Compose file with a pinned tag for production.

Keep the top-level settings from the example and replace the sample provider block with any of the blocks below. You can put several provider blocks in one file. Replace the illustrative repository paths with repositories you can read.

| Setting | Purpose |
| --- | --- |
| `database` | SQLite file for polling state and pending messages. Relative paths are resolved from the worker's current directory. Reuse the file across restarts. |
| `max_concurrent_refreshes` | Maximum number of repositories being refreshed concurrently. |
| `mqtt.host`, `mqtt.port` | Broker address and port. The worker uses plain MQTT over TCP. |
| `mqtt.topic_prefix` | Prefix for topics such as `dev-events/gitlab.example.org`. Subscribe to `dev-events/#` for all hosts. |
| `mqtt.client_id` | MQTT client identifier. Use a distinct ID for each worker sharing a broker. |
| `mqtt.username_env`, `mqtt.password_env` | Optional environment variable names for broker credentials. Set both together. |
| `providers.key` | Unique, stable instance name. Keep it when editing an existing subscription so the worker can reuse its polling state. |
| `providers.poll_interval_seconds` | Poll interval for the provider's repositories. |
| `providers.token_env` | Environment variable name holding an API token. Set the variable in the environment of the worker process before starting it. |

The hostname comes from the provider's canonical repository web URL, so
GitHub publishes under `dev-events/github.com` even though its API uses
`api.github.com`. The hostname excludes the URL port and path. An existing
config can use `mqtt.topic` for an exact topic. Configure one of `topic_prefix`
or `topic`.

Add a separate `[[providers.repositories]]` block for each repository under that provider. Each block can set `subject` to a replacement HTTP(S) URL or `omit_subject = true` to leave it out. Use `omit_pr_fields` to omit any of `source_repo`, `source_branch`, `target_repo`, and `target_branch` from pull request events.

## Provider configuration

### GitHub.com

Use `owner/repository` for `path`. The example works with anonymous access. For private repositories or a higher API quota, set `DEVEVENTS_GITHUB_TOKEN` and uncomment `token_env`. A fine-grained personal access token should cover the selected repositories and grant read access to Contents and Pull requests. Use the current owner and repository name if a repository has moved. [GitHub repository activity](https://docs.github.com/en/rest/repos/repos#list-repository-activities) · [GitHub pull requests](https://docs.github.com/en/rest/pulls/pulls#list-pull-requests)

```toml
[[providers]]
key = "github-public"
kind = "github"
api_base = "https://api.github.com/"
poll_interval_seconds = 300
# token_env = "DEVEVENTS_GITHUB_TOKEN"

[[providers.repositories]]
path = "github/rest-api-description"
```

### GitLab.com

Use the full project path, including any subgroups. Keep the slashes as written in the project URL. Set `DEVEVENTS_GITLAB_COM_TOKEN` to a GitLab access token with `read_api` and access to the project. The worker sends it in the `PRIVATE-TOKEN` header. [GitLab token scopes](https://docs.gitlab.com/security/tokens/access_token_scopes/) · [GitLab REST authentication](https://docs.gitlab.com/api/rest/authentication/)

```toml
[[providers]]
key = "gitlab-com"
kind = "gitlab"
api_base = "https://gitlab.com/api/v4/"
poll_interval_seconds = 300
token_env = "DEVEVENTS_GITLAB_COM_TOKEN"

[[providers.repositories]]
path = "engineering/platform/service"
```

### Self-hosted GitLab

Set `api_base` to your instance's REST API root. This example uses an installation under `/gitlab`. For an instance served from the root of the host, use `https://gitlab.example.org/api/v4/`. Keep the installation prefix in `api_base` and use only the project namespace and name in `path`. Set `DEVEVENTS_GITLAB_INTERNAL_TOKEN` to a `read_api` token issued by that instance. Use HTTPS with a certificate the worker can verify. [GitLab REST authentication](https://docs.gitlab.com/api/rest/authentication/)

```toml
[[providers]]
key = "gitlab-internal"
kind = "gitlab"
api_base = "https://gitlab.example.org/gitlab/api/v4/"
poll_interval_seconds = 300
token_env = "DEVEVENTS_GITLAB_INTERNAL_TOKEN"

[[providers.repositories]]
path = "engineering/platform/service"
```

### Bitbucket Cloud

Use `workspace/repository-slug`, as shown in the Bitbucket repository URL. Set `DEVEVENTS_BITBUCKET_TOKEN` to a bearer credential, such as a repository access token with Repository Read and Pull Requests Read. For OAuth, supply the access token and replace it when it expires. The worker sends `Authorization: Bearer` and has no OAuth refresh or HTTP Basic authentication flow. [Bitbucket Cloud authentication](https://developer.atlassian.com/cloud/bitbucket/rest/intro/#authentication) · [Bitbucket Cloud scopes](https://developer.atlassian.com/cloud/bitbucket/bitbucket-cloud-rest-api-scopes/)

```toml
[[providers]]
key = "bitbucket-cloud"
kind = "bitbucket"
api_base = "https://api.bitbucket.org/2.0/"
poll_interval_seconds = 300
token_env = "DEVEVENTS_BITBUCKET_TOKEN"

[[providers.repositories]]
path = "my-workspace/my-repository"
```

### Codeberg

Use `owner/repository`. For an anonymously readable repository, leave `token_env` commented. For authenticated access, set `DEVEVENTS_CODEBERG_TOKEN` and uncomment it. Use a token with `read:repository` for ref and pull request snapshots. Add `read:issue` to allow the pull request timeline when available. The worker uses Forgejo's `Authorization: token` header. Ordinary accounts use ref snapshots. [Forgejo API authentication](https://forgejo.org/docs/latest/user/api/usage/) · [Forgejo token scopes](https://forgejo.org/docs/v17.0/user/authentication/token-scope/)

```toml
[[providers]]
key = "codeberg"
kind = "codeberg"
api_base = "https://codeberg.org/api/v1/"
poll_interval_seconds = 300
# token_env = "DEVEVENTS_CODEBERG_TOKEN"

[[providers.repositories]]
path = "my-owner/my-repository"
```

## Discover all repositories in a namespace

Use a trailing `/*` to subscribe to all repositories visible to the provider
credentials in an organisation, group, or workspace. Use credentials that can
list repositories in the namespace as well as read their contents and pull
requests. Put the wildcard in a
`[[providers.repositories]]` block under an existing provider:

```toml
[[providers.repositories]]
path = "my-group/platform/*"
omit_pr_fields = ["source_branch"]

[[providers.repositories]]
path = "my-group/platform/infra"
omit_subject = true
omit_pr_fields = ["source_branch"]
```

On GitHub and Codeberg, use the organisation slug, such as `my-org/*`.
On Bitbucket Cloud, use the workspace slug, such as `my-workspace/*`.
On GitLab.com and self-hosted GitLab, use the full group path. GitLab also
discovers projects in descendant subgroups and excludes projects merely shared
with the selected group.

The worker checks for matches at startup and at the provider's polling interval.
The first successful poll of a newly discovered repository establishes a quiet
baseline. An explicit repository entry supplies all settings for that repository.
When wildcard entries overlap, the most specific namespace supplies the settings.

A failed or incomplete listing keeps the previous matches. After a complete
listing drops a repository from every selector, the worker stops polling it
unless it also has an explicit entry. Its SQLite state and any pending MQTT
messages remain available.

Discovered repositories can receive authenticated webhook deliveries through the
same provider URL as explicitly listed repositories. Configure deliveries in the
hosting service, using a namespace-wide hook where your host and account support
one.

## Optional webhooks

Set `http.enabled = true` and choose `http.bind`. On each provider block that should accept webhooks, set `webhook_secret_env` to the name of an environment variable holding the provider's webhook secret. Configure the provider to send push and pull request or merge request deliveries to the worker's HTTPS endpoint at `/webhooks/<providers.key>`. For GitLab, also enable tag push events if you want tag pushes to wake the worker. The worker's HTTP listener can sit behind a TLS-terminating reverse proxy.

Scheduled polling continues whether or not webhooks are configured. Snapshot-based polling can miss intermediate changes between reads.

### Complete configuration with webhooks

This example runs one publisher process with five provider instances and two repositories per instance. All instances share the same MQTT prefix, with a separate topic for each Git service hostname. Replace the sample repository paths and self-hosted GitLab URL, then set every environment variable named in the file before starting the worker.

```toml
database = "publisher.sqlite3"
max_concurrent_refreshes = 4

[mqtt]
host = "127.0.0.1"
port = 1883
topic_prefix = "dev-events"
client_id = "hosted-git-publisher"

[http]
enabled = true
bind = "127.0.0.1:8080"

[[providers]]
key = "github-com"
kind = "github"
api_base = "https://api.github.com/"
poll_interval_seconds = 300
token_env = "DEVEVENTS_GITHUB_TOKEN"
webhook_secret_env = "DEVEVENTS_GITHUB_WEBHOOK_SECRET"

[[providers.repositories]]
path = "my-org/service"

[[providers.repositories]]
path = "my-org/tools"

[[providers]]
key = "gitlab-com"
kind = "gitlab"
api_base = "https://gitlab.com/api/v4/"
poll_interval_seconds = 300
token_env = "DEVEVENTS_GITLAB_COM_TOKEN"
webhook_secret_env = "DEVEVENTS_GITLAB_COM_WEBHOOK_SECRET"

[[providers.repositories]]
path = "my-group/platform/service"

[[providers.repositories]]
path = "my-group/platform/tools"

[[providers]]
key = "gitlab-internal"
kind = "gitlab"
api_base = "https://gitlab.example.org/gitlab/api/v4/"
poll_interval_seconds = 300
token_env = "DEVEVENTS_GITLAB_INTERNAL_TOKEN"
webhook_secret_env = "DEVEVENTS_GITLAB_INTERNAL_WEBHOOK_SECRET"

[[providers.repositories]]
path = "engineering/platform/service"

[[providers.repositories]]
path = "engineering/platform/tools"

[[providers]]
key = "bitbucket-cloud"
kind = "bitbucket"
api_base = "https://api.bitbucket.org/2.0/"
poll_interval_seconds = 300
token_env = "DEVEVENTS_BITBUCKET_TOKEN"
webhook_secret_env = "DEVEVENTS_BITBUCKET_WEBHOOK_SECRET"

[[providers.repositories]]
path = "my-workspace/service"

[[providers.repositories]]
path = "my-workspace/tools"

[[providers]]
key = "codeberg"
kind = "codeberg"
api_base = "https://codeberg.org/api/v1/"
poll_interval_seconds = 300
token_env = "DEVEVENTS_CODEBERG_TOKEN"
webhook_secret_env = "DEVEVENTS_CODEBERG_WEBHOOK_SECRET"

[[providers.repositories]]
path = "my-owner/service"

[[providers.repositories]]
path = "my-owner/tools"
```

Save this as `~/.config/dev-events/hosted-git-publisher.toml` and start it with `dev-events-hosted-git-publisher`. In this example the worker listens on loopback. A reverse proxy on the same machine can forward requests from the public HTTPS endpoint to port 8080.

For each listed repository, create a webhook in the hosting service and use the secret from its provider instance's `webhook_secret_env` variable. For this example, the resulting webhooks are:

| Provider instance | Delivery URL | Events |
| --- | --- | --- |
| GitHub.com | `https://events.example.org/webhooks/github-com` | Push, Create, Delete, Pull request |
| GitLab.com | `https://events.example.org/webhooks/gitlab-com` | Push, Tag push, Merge request |
| Self-hosted GitLab | `https://events.example.org/webhooks/gitlab-internal` | Push, Tag push, Merge request |
| Bitbucket Cloud | `https://events.example.org/webhooks/bitbucket-cloud` | Repository push, Pull request created, updated, merged, and declined |
| Codeberg | `https://events.example.org/webhooks/codeberg` | Push, Create, Delete, Pull request |

Each webhook is a request to poll that repository sooner. Keep the polling schedule enabled so the worker can catch up after a missed delivery.

For the published JSON fields and event types, see [MESSAGE-FORMAT.md](MESSAGE-FORMAT.md).
