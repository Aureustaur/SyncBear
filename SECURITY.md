# Security Policy

## Supported Versions

Only the latest release receives security patches.

| Version | Supported |
| ------- | --------- |
| 0.1.x   | Yes       |

## Reporting a Vulnerability

If you discover a security vulnerability in SyncBear, do not open a public issue.

Report vulnerabilities privately via [GitHub Security Advisories](https://github.com/Aureustaur/SyncBear/security/advisories/new).

### High-Priority Surfaces

SyncBear synchronizes local directories with remote storage providers and manages credentials. We prioritize reports affecting:

- **Credential handling**: leakage of OAuth2 tokens, WebDAV app passwords, or Secret Service keyring entries in logs, state databases, or error output.
- **Filesystem boundaries**: path traversal, symlink escapes, or unintended file deletion when a remote/NAS mount is absent.
- **Transport and state integrity**: TLS validation bypasses, memory ceiling (`RamBudget`) bypasses, or SQLite WAL state corruption.

SyncBear has no telemetry, analytics, or vendor cloud backend; it communicates only with endpoints configured by the user.

### Triage Expectations

- Submissions will be acknowledged and triaged as quickly as possible.
- Verified fixes will be published with a release tag and a security advisory before details are made public.
- Please include the affected version, platform, and a minimal reproducer.
