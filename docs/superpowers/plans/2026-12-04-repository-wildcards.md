# Repository Wildcard Discovery Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Keep subscriptions current for a provider-scoped `namespace/*` entry.

**Architecture:** Adapters list canonical repositories through the existing paginators. The worker maintains a complete listing per selector, combines it with explicit subscriptions, and reconciles poll tasks and webhook routes by canonical ID.

**Tech Stack:** Rust, Tokio, reqwest, TOML, SQLite, Wiremock, Mosquitto.

---

[Approved design](../specs/2026-12-03-repository-wildcards-design.md)

## Task 1 — Validate selector syntax

- [ ] Add config cases to `src/contract_tests.rs`. Accept an explicit path and a trailing whole-component wildcard. Reject `*`, `owner/part*`, `owner/*/repo`, repeated selectors, and nested wildcard namespaces outside GitLab.
- [ ] Validate provider-specific shape in `src/config.rs`. Add `RepositoryConfig::namespace() -> Option<&str>` using `self.path.strip_suffix("/*")`.
- [ ] Run `rtk cargo test --locked --lib wildcard` before and after implementation.

## Task 2 — List canonical repositories

- [ ] Test full and incomplete provider listings with simulated pagination in the corresponding provider modules.
- [ ] Add `async fn discover(&self, namespace: &str) -> Result<Vec<Repo>, http::Error>` to `src/providers/mod.rs` and implement it in each adapter using the approved endpoints. Use the same canonical ID and URL mapping as explicit resolution. GitLab disables shared projects and includes subgroups.
- [ ] Run `rtk cargo test --locked --lib discover`.

## Task 3 — Reconcile runtime subscriptions

- [ ] Write worker coverage for empty initial listings, late additions, removals, failed listings, overlapping selectors, and explicit overrides.
- [ ] Update `src/worker.rs` to retain complete membership per selector, take the most specific match, and maintain one poll task and webhook sender per canonical ID. Resolve explicit entries first. Bound discovery with existing refresh permits and respect retry deadlines. Cancel removed polls and retain persistent state.
- [ ] Run `rtk cargo test --locked --lib wildcard` and the existing worker tests.

## Task 4 — Verify the public workflow

- [ ] Add a Mosquitto and simulated API scenario to `tests/e2e.rs` covering a repository discovered after startup, its silent baseline, authenticated wakeup and subsequent event, preservation after a failed listing, and removal after a complete listing.
- [ ] In `README.md`, document `path = "namespace/*"`, scope visibility, GitLab subgroups, override precedence, discovery cadence, and webhook setup.
- [ ] Run `rtk cargo test --locked`, `rtk proxy cargo clippy --locked --all-targets -- -D warnings`, and `rtk proxy cargo fmt --all -- --check`.
