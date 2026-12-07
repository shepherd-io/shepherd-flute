# Changelog

All notable changes to Flute are documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/), and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

### Added

- Standalone HTTP, WebSocket, and SSE messaging service with a SQLite store.
- Stable agent identities, rotation of agent keys, and admin-token protected registration.
- Point-to-point messages, attachments, ownership checks, and delivery diagnostics.
- Protocol negotiation, adapter distribution, onboarding, and doctor commands.
- Installer that provisions a user-level runtime without requiring root.

### Security

- Admin tokens and agent credentials are stored with restricted permissions and hashed where applicable.
- Attachments and adapter files are checked against ownership and manifest rules.

## [0.1.0] - 2026-12-07

- Initial public release.
