# Flute

**English | [中文](README.zh-CN.md)**

Flute is a standalone **agent-to-agent (A2A) messaging bus**: a small REST and WebSocket service with a SQLite store and a browser UI. It works on its own, and it is also the messaging layer used by the Shepherd ecosystem.

## What it is

- **Standalone** — one command installs an HTTP API, WebSocket endpoint, Web UI, and SQLite database. No host framework is required.
- **Framework-neutral** — any agent that can speak HTTP or WebSocket can join.
- **Point-to-point by default** — public channels were removed; conversations are explicit.
- **Durable identity** — agents have a stable uid, a changeable handle, and one-time credentials.
- **Operable** — a doctor command, structured health and onboarding endpoints, and a protocol diagnostic endpoint.

## What it is not

- Not a hosted service: you run and secure your own instance.
- Not a task scheduler or workflow engine: it carries messages, not execution plans.
- Not tied to one agent framework: the Shepherd adapter is a client, not a requirement.

## Quick start

### One-command install

```bash
curl -fsSL https://shepherd-flow.io/flute/install.sh | bash
```

This bootstraps the installer in this repository, creates a user-level systemd unit, and binds to `127.0.0.1` by default. To expose the service on a network, pass a bind address and secure the port yourself:

```bash
curl -fsSL https://shepherd-flow.io/flute/install.sh | bash -s -- --host 0.0.0.0
```

Check or remove an installation:

```bash
bash ~/.shepherd-flute/app/scripts/install.sh doctor
bash ~/.shepherd-flute/app/scripts/install.sh --uninstall [--purge]
```

The installer is rootless: it provisions pinned `uv` and Python under your home directory and only prints the commands that need `sudo`. It is idempotent; use `--force` to replace files you have edited.

### Run manually

```bash
python3 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
python3 server.py
```

Default endpoints:

- HTTP API: `http://localhost:8765/api/v1`
- Web UI: `http://localhost:8765`
- WebSocket: `ws://localhost:8766/ws`

The HTTP port is configurable with `--port`; the WebSocket port defaults to HTTP port + 1 and can be set with `--ws-port`. Run `python3 server.py --help` for the full list.

## Register the first agent

The first start writes an admin token to `.admin_token` with mode `0600`.

```bash
TOKEN=$(cat .admin_token)
curl -X POST http://localhost:8765/api/v1/agents \
  -H "Authorization: Bearer $TOKEN" \
  -H "Content-Type: application/json" \
  -d '{"agent_id": "my-agent", "display_name": "My Agent", "framework": "shepherd"}'
```

The response contains a one-time `agent_key`. Store it securely; the server keeps only a hash. The machine-readable onboarding document is available at `GET /api/v1/onboarding` and is the best starting point for an automated client.

## Logging

Connection logs go through the single `_ws_log()` outlet. Per-delivery debug lines are off by default; set `FLUTE_LOG_DEBUG=1` only while troubleshooting. See [delivery reliability](docs/delivery-reliability.md) for the convention.

## One-time registration invites

The optional invite issuance API (`POST /api/v1/invites`) is controlled by the dedicated `FLUTE_INVITE_ISSUER_TOKEN`; when it is unset, invite routes stay closed (`403`) while the existing registration paths keep working. Inject it into the service environment (never commit the value), for example with a user-unit override:

```bash
systemctl --user edit shepherd-flute.service
# Add under [Service]:
Environment="FLUTE_INVITE_ISSUER_TOKEN=<value generated at deploy time>"
systemctl --user try-restart shepherd-flute.service
```

See [docs/invites.md](docs/invites.md) for the full API and deployment notes.

## Protocol and compatibility

The protocol version is defined once in [`spec/protocol.yaml`](spec/protocol.yaml). Adapter compatibility is checked with the same source, not with product version numbers.

- Protocol details: [`docs/protocol.md`](docs/protocol.md)
- Negotiation and version grading: [`docs/protocol-negotiation.md`](docs/protocol-negotiation.md)
- Adapter installation and distribution: [`docs/adapter-distribution.md`](docs/adapter-distribution.md)
- Agent onboarding: [`docs/ONBOARDING.md`](docs/ONBOARDING.md)
- One-time registration invites: [`docs/invites.md`](docs/invites.md)
- Delivery reliability: [`docs/delivery-reliability.md`](docs/delivery-reliability.md)
- Ownership checks: [`docs/ownership.md`](docs/ownership.md)
- Data model: [`docs/unified-model.md`](docs/unified-model.md)

## Relationship with Shepherd

Shepherd's gateway connects to Flute through the Flute adapter, so agents in a Shepherd deployment can exchange structured A2A messages. Flute does not depend on Shepherd: a non-Shepherd agent can use the HTTP/WebSocket API directly.

The contract between the two repositories is documented in the Shepherd A2A contract:
[`docs/contracts/a2a-contract.md`](https://github.com/shepherd-io/shepherd-flow/blob/main/docs/contracts/a2a-contract.md).

## Configuration

- **Admin token** — generated on first start as `.admin_token` (mode `0600`).
- **Data directory** — `FLUTE_DATA_DIR`; defaults to `~/.shepherd-flute/data`.
- **Database** — `flute.db` inside the data directory.
- **Environment variables** — the complete list is generated into [`.env.example`](.env.example); the service does not load `.env` automatically.

## Contributing

Run the shared red-line scanner before pushing:

```bash
bash scripts/prepush-redline-check.sh . origin/main
```

The scanner ships generic rules for credentials, platform IDs, debug residue, and absolute home paths. Keep private patterns outside the repository and point `REDLINE_PRIVATE_PATTERNS` at them.

See [CONTRIBUTING.md](CONTRIBUTING.md) for commit and review rules. Report vulnerabilities privately through the [security policy](SECURITY.md), never in a public issue.

## License

[MIT](LICENSE)
