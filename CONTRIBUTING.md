# Contributing to Flute Post

Flute Post is a standalone agent-to-agent messaging bus: REST API, WebSocket, SSE, SQLite and a small Web UI. It also serves as the A2A transport for the Shepherd ecosystem, but it must remain useful on its own.

This guide covers the development workflow, commit contract and review bar.
Read [AGENTS.md](AGENTS.md) first for the repository map.

## Before you start

- Search existing issues before opening a new one.
- Keep changes focused: one problem, one PR.
- Security and data-loss fixes come first; documentation is welcome.

## Development setup

```bash
python3 -m pip install -r requirements.txt
python3 -m pytest -q
python3 server.py            # HTTP 8765, WS 8766
```

Tests: `python3 -m pytest -q`.

## Commit messages

Follow [Conventional Commits](https://www.conventionalcommits.org/):

- `feat(scope): ...` — new capability, **must** reference a public issue
- `fix(scope): ...` — bug fix
- `refactor(scope): ...` — no behavior change
- `docs(scope): ...` / `chore(scope): ...` — documentation and housekeeping
- `perf` / `test` / `style` / `build` / `ci` / `revert` are also accepted

Rules:

- Subject: imperative, English, at most 100 characters.
- Body: wrap at 72 characters; use `git commit -F <file>` for multi-line
  messages instead of a multi-line `-m`.
- `feat` needs `Refs #N`, `Closes #N` or `Fixes #N`; public issue numbers only.
- Never put internal task / card / story ids, internal agent names, private
  project names, real platform IDs, host absolute paths, or credentials in a
  message, file, test fixture or doc.
- One commit, one scope. If a change spans modules, split it or name every
  module in the subject.
- Author and committer must be the same human account; machine defaults are
  rejected.
- Do not rewrite published history. `main` is append-only; fix published
  mistakes with a new commit.

## Preflight

[`scripts/dev-preflight.sh`](scripts/dev-preflight.sh) is the single gate for
humans and agents:

```bash
bash scripts/dev-preflight.sh start
bash scripts/dev-preflight.sh commit
bash scripts/dev-preflight.sh push
bash scripts/dev-preflight.sh check-message --message /tmp/msg.txt
```

Exit codes: `0` pass, `1` rule violation, `2` usage / environment error /
empty scan. An empty scan is not a pass.

The scanner has a generic layer in the repository and an optional private
layer for each contributor's machine. Never commit a private word list.

## Pull requests

1. Branch from `main` and keep the PR to one concern.
2. Run the tests and the preflight gate.
3. Fill in [.github/PULL_REQUEST_TEMPLATE.md](.github/PULL_REQUEST_TEMPLATE.md).
4. Reference the public issue.
5. Wait for CI: preflight, history check and the repository's test workflow.
6. Do not force-push `main`; do not rewrite shared history.
7. Automated workspaces commit locally; a human maintainer performs the push.

Aim for a reviewable size: above roughly 800 changed lines (or 500 for complex
logic), split the work into smaller PRs.

## License

By contributing, you agree that your contributions are licensed under the
repository's [LICENSE](LICENSE).
