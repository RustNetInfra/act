# Changelog

All notable changes to this project are documented in this file. The format is
based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/) and the project
uses semantic versioning for its public CLI and wire behavior.

## [Unreleased]

## [0.4.1] - 2027-01-02

### Changed

- Renamed the CLI crate package from `act-cli` to `act-cmd` for crates.io
  publication; the binary remains `act`.

### Fixed

- Cancelling or timing out a host step now terminates the entire step process
  group on Unix instead of leaving descendant processes running.

## [0.4.0] - 2026-12-28

### Added

- Gitea and Forgejo workflow support, including forge-aware event and API handling.
- Workflow health checks, `workflow_call` validation, and file-backed token input.
- Structured `engine_*` debug trace events across runner planning, matrices,
  expressions, conditions, jobs, steps, actions, containers, reusable workflows,
  services, context environments, and workflow commands. Tracing is emitted only
  under verbose/debug output and never includes secret values, evaluated
  expression result text, or raw workflow-command argument payloads.
- Durable split-mode worker identities: scheduler state persists SHA-256 token
  hashes with generation counters, supports token rotation and revocation, and
  exposes admin endpoints plus `act-scheduler workers list|rotate|revoke`.
- Workers transparently re-register once on an HTTP 401 unless revoked, and fail
  closed when the scheduler rejects a revoked identity.
- Durable cloud pool and on-demand scheduler state in `cloud-state.json`; healthy
  pool hosts are adopted after restart, stale/legacy instances are retried for
  destruction, and on-demand reservations/counts persist until cleanup succeeds.
- Versioned action cache support via `--use-new-action-cache`.
- Conditional/multipart cache HTTP downloads, byte-range/`HEAD` support, strict
  `direct` cache transfer validation, and server-side multipart cache composition.
- Expanded container options (namespaces/cgroups, devices/GPU requests, storage and
  log options, resource limits, restart policy, and related fields), applied to
  Docker action containers under the configured options policy.
- Permission, environment-selection, action-resolution/cache, and reusable-workflow
  structured debug diagnostics.

### Changed

- `GITHUB_TOKEN` exposure now fails closed: the opaque token is exposed only when
  effective permissions are unrestricted (`write-all` or undeclared); narrowed
  permissions suppress the token and remove reserved `GITHUB_TOKEN` secrets.
- Scheduler plans jobs by `needs` and persists snapshots outside the state lock.
- YAML parsing now decodes explicit `!!binary` values as UTF-8 text, canonicalizes
  custom/core tag names for Go-compatible typed-field diagnostics, and reports
  marker-only `---` documents at the following line/column.
- Release packages now include `act-scheduler` and `act-worker` alongside `act`.

### Fixed

- Nested reusable workflows now propagate results and outputs through every level
  to the outermost caller.
- Reusable-workflow failure and skip semantics are preserved when propagating
  nested results.
- Artifact/cache service lifecycle and protocol behavior emit structured events
  and avoid starting services during dry runs.
- Cloud instance destruction failures retain reservations and state until cleanup
  succeeds instead of silently dropping ownership.

## [0.3.0] - 2026-12-24

### Added

- Split scheduler/worker execution mode with cloud `runs-on` targets and SSH workers.
- Remote artifact/cache storage backends and cache lifecycle management.
- Trigger filters, job policies, and expanded project/CLI surface.
- Release packages for Linux, Windows, Debian/Ubuntu, Fedora/RHEL, and Arch Linux.

## [0.2.91] - 2026-12-24

### Added

- Debian, RPM, and Arch Linux release packages.

[0.4.1]: https://github.com/RustNetInfra/act/compare/v0.4.0...v0.4.1
[0.4.0]: https://github.com/RustNetInfra/act/compare/v0.3.0...v0.4.0
[0.3.0]: https://github.com/RustNetInfra/act/releases/tag/v0.3.0
[0.2.91]: https://github.com/RustNetInfra/act/releases/tag/v0.2.91
