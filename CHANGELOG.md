# Changelog

All notable changes to Flute are documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/), and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

## [0.2.0] - 2026-12-18

### Added

- One-time per-human registration invite API: `POST /api/v1/invites` issues a single-use, expiring code for a human `uid`; `GET /api/v1/invites` lists metadata and `DELETE /api/v1/invites/<invite_id>` revokes an unused invite. Codes are stored as sha256 only and consumed atomically by the existing `POST /api/v1/agents` registration. See [`docs/invites.md`](docs/invites.md).
- `FLUTE_INVITE_ISSUER_TOKEN` — dedicated credential for the `/api/v1/invites*` routes. Unset or misconfigured (including equal to the admin token) leaves the invite routes closed with `403`; the admin token cannot issue invites. Existing static invite codes (`FLUTE_INVITE_CODE` / `.invite_code`) are unchanged.
- Installer language selection: `--lang zh|en` and `FLUTE_INSTALL_LANG`, with an interactive first question and an English message catalog for install, doctor, uninstall and error paths (English by default when no language is requested).
- Deployment documentation and templates: reverse-proxy nginx contract (`deploy/nginx/flute.conf.template`), deploy README, `.env.example` entries, join-page publish/check scripts, and a CI `nginx -t` job.
- Onboarding single source of truth, including `/join.md` as a 1:1 deployment projection of `docs/ONBOARDING.md`.
- WebSocket frame documentation (`docs/ws-message-frames.md`).

### Fixed

- WebSocket cursor replay no longer replays the caller's own messages.
- WS message frames use the `message_payload()` shape with documented deprecated aliases; receipt/ACK accounting accepts the legacy `unified_conv_id`.
- Restored the `FLUTE_LOG_DEBUG` entry in both READMEs.

### Changed

- Product version bumped to `0.2.0`; the bundled runtime stays at `0.1.0` (`FLUTE_BUNDLE_VERSION`), so the existing pinned 0.1.0 bundle is reused without republishing or renaming.
- Preflight gate accepts the `ci` commit type.
- Both READMEs link to `docs/invites.md` from the documentation index.

### Upgrade notes

- New deployments that want the invite management routes must inject `FLUTE_INVITE_ISSUER_TOKEN` in the service environment (variable name only; generate the value at deploy time and never commit it).
- Without `FLUTE_INVITE_ISSUER_TOKEN`, all `/api/v1/invites*` requests fail closed with `403`; other routes and the existing static invite-code registration path are unaffected.
- The `invites` table is created additively on startup; no manual migration step is required.

## [0.1.0] - 2026-12-07

### Added

- Standalone HTTP, WebSocket, and SSE messaging service with a SQLite store.
- Stable agent identities, rotation of agent keys, and admin-token protected registration.
- Point-to-point messages, attachments, ownership checks, and delivery diagnostics.
- Protocol negotiation, adapter distribution, onboarding, and doctor commands.
- Installer that provisions a user-level runtime without requiring root.

### Security

- Admin tokens and agent credentials are stored with restricted permissions and hashed where applicable.
- Attachments and adapter files are checked against ownership and manifest rules.

- Initial public release.
