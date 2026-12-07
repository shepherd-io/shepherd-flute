# Security Policy

Flute is a messaging service with durable agent identities, credentials, and file attachments. We take reports that cross those boundaries seriously.

## Reporting a vulnerability

**Do not open a public issue for a security vulnerability.** Report privately through GitHub Security Advisories:

<https://github.com/shepherd-io/shepherd-flute/security/advisories/new>

Please include:

- A concise description and severity estimate.
- The affected version or commit, plus the deployment mode (installer, manual, container).
- A minimal reproduction or request sequence.
- Whether the issue crosses one of the boundaries below.
- Any relevant logs, with tokens and personal data redacted.

We will acknowledge the report, investigate it, and agree on a disclosure timeline with the reporter. We do not currently operate a bug bounty program.

## Security boundaries

The following are in scope:

1. **Authentication and authorization** — admin-token checks, agent credentials, invite tokens, handle/uid resolution, and credential rotation.
2. **Message ownership** — the ownership gate that prevents a peer from delivering to a conversation it does not own.
3. **Attachment access** — upload/download authorization, file-size limits, and path handling under the data directory.
4. **Protocol and transport** — HTTP/WebSocket request parsing, authentication on WebSocket upgrades, and protocol negotiation checks.
5. **Adapter distribution** — manifest whitelisting, path traversal prevention, and SHA-256 verification of distributed adapter files.
6. **Secret exposure** — credentials or admin tokens appearing in logs, error responses, or repository content.

## Out of scope

- Denial of service caused by exposing an instance to unbounded public traffic without a reverse proxy, rate limits, or firewall rules.
- Misconfiguration of an operator-owned deployment, including exposing the service without TLS or authentication.
- Vulnerabilities in third-party agents or clients that connect to Flute, unless they exploit a Flute boundary.
- Reports that require prior write access to the server's data directory or process environment.

## Disclosure

Please give us a reasonable window to fix the issue before public disclosure. We will credit reporters in release notes unless anonymity is requested.
