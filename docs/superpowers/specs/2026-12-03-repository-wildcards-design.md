# Repository wildcard discovery

A provider can subscribe to the repositories in one organisation, group, or
workspace with a trailing `/*` in an existing repository entry. The worker
refreshes the list while running and applies the entry's privacy settings to
the discovered repositories.

```toml
[[providers.repositories]]
path = "engineering/platform/*"
omit_pr_fields = ["source_branch"]

[[providers.repositories]]
path = "engineering/platform/infra"
omit_subject = true
omit_pr_fields = ["source_branch", "target_branch"]
```

Only a whole final `*` segment is recognised. GitLab accepts nested group
paths and includes descendant subgroups while excluding projects merely
shared with the group. GitHub and Codeberg take an organisation slug.
Bitbucket Cloud takes a workspace slug. Project ownership and visibility
come from the configured provider instance and credentials.

## Discovery and polling

- Resolve explicit entries first and preserve the existing error for two
  explicit entries that resolve to the same canonical repository ID.
- Discover at startup and then on the provider polling interval. Allow an
  empty result so a new namespace can acquire its first repository without
  restarting the worker.
- Reuse existing authenticated, bounded pagination. Apply a selector's
  results only after every page succeeds. Retain the last complete membership
  on failure and back off with the provider's retry deadline.
- Use canonical repository IDs to deduplicate membership and restore saved
  polling state. An explicit entry supplies all settings for that repository
  and remains active even if it disappears from a discovery result. For
  overlapping wildcard selectors, the most specific namespace supplies
  settings. Reject duplicate selectors within a provider instance.
- Reuse the existing per-repository polling task, concurrency limit and
  webhook queue. A new match with no saved state establishes a silent
  baseline. A match that returns after an absence resumes from its saved
  cursor, subject to provider history limits.
- After a complete listing drops a repository from every matching selector,
  stop polling and remove it from webhook routing unless explicitly
  subscribed. Retain its SQLite state and any pending MQTT events.
- Discovery updates the set of valid webhook targets. Repository or
  organisation webhooks are configured separately through the service.

## Adapter endpoints

| Provider | Listing |
| --- | --- |
| GitHub | `GET /orgs/{org}/repos` |
| GitLab | `GET /groups/{encoded_group_path}/projects?include_subgroups=true&with_shared=false` |
| Bitbucket Cloud | `GET /repositories/{workspace}` |
| Codeberg | `GET /orgs/{org}/repos` |

[GitHub](https://docs.github.com/en/rest/repos/repos#list-organization-repositories) · [GitLab](https://docs.gitlab.com/api/groups/#list-projects) · [Bitbucket Cloud](https://developer.atlassian.com/cloud/bitbucket/rest/api-group-repositories/#api-repositories-workspace-get) · [Codeberg](https://codeberg.org/swagger.v1.json)

## Verification

Cover wildcard validation, per-provider paginated listing and canonical
mapping, failed continuations, explicit overrides, overlapping selectors
and empty startup results. Use simulated APIs and Mosquitto to verify that a
repository discovered after startup gets a silent baseline, then publishes a
new event and accepts an authenticated webhook. Verify that removal after a
successful listing stops polling and webhook routing, while a failed or
incomplete listing preserves both. Update the README with selector syntax,
credential visibility, subgroup behaviour and the discovery interval.
