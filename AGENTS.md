# Flute Post — Agent Instructions

Flute Post is a standalone agent-to-agent messaging bus: REST API, WebSocket, SSE, SQLite and a small Web UI. It also serves as the A2A transport for the Shepherd ecosystem, but it must remain useful on its own.

Read [CONTRIBUTING.md](CONTRIBUTING.md) before changing code. That file is the
contract; this file is the map.

## Repository map

```
server.py                 HTTP + WebSocket entry point
adapters/                 framework adapters (Hermes and others)
unified_delivery.py       delivery / retry / ownership rules
unified_messages.py       message model and persistence
identity.py               agent and human identity
tests/                    pytest suite (isolated temp data dirs)
scripts/                  install, migration, redline, packaging
dist/                     bootstrap installer
```

## Commands

```bash
python3 -m pip install -r requirements.txt
python3 -m pytest -q
python3 server.py            # HTTP 8765, WS 8766
```

The preflight gate is the same contract for humans and coding agents:

```bash
bash scripts/dev-preflight.sh start     # checkout sanity + read order
bash scripts/dev-preflight.sh commit    # staged diff + optional message file
bash scripts/dev-preflight.sh push      # unpushed commits: messages + redline
```

## Public-history rules

- Use [Conventional Commits](https://www.conventionalcommits.org/) for every commit.
- `feat` must reference a public GitHub issue (`Refs #N`, `Closes #N` or `Fixes #N`).
- Never put internal task / card / story ids, internal agent names, private
  project names, real platform IDs, host absolute paths, or credentials in a
  commit, a file, a test fixture or a doc.
- Keep the mapping between internal work items and public issues outside the
  repository.
- Author and committer must be the same human account; do not use a machine
  default identity.
- Write commit subjects in English. User-facing strings may be bilingual.
- One commit, one scope; split a cross-module change or name every module in
  the subject.

## Boundaries

Do not commit runtime data, SQLite files, generated bundles, or a real `.env`. The service does not auto-load `.env`; deployment injects environment variables.

Do not force-push `main`, do not rewrite published history, and do not push
from an automated/card-scoped workspace without a human maintainer's explicit
approval.
