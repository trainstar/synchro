# Security Policy

## Supported Versions

Security fixes are backported to the active release line listed in `VERSION` and the [support policy](docs/src/content/docs/reference/support-policy.mdx).

| Version | Supported |
| --- | --- |
| `0.4.x` (current) | Yes |
| `< 0.4.0` | No |

## Reporting a Vulnerability

Do **not** open a public GitHub issue for security vulnerabilities.

Instead, report vulnerabilities privately through GitHub Security Advisories:

- Open a private report at <https://github.com/trainstar/synchro/security/advisories/new>.

Include:

- A clear description of the issue and affected component (`synchro_pg`, `synchrod-pg`, Swift, Kotlin, or React Native).
- Minimal reproduction steps or proof of concept.
- Potential impact (e.g., cross-tenant scope leak, auth bypass, SQL injection, privilege escalation).

We aim to acknowledge reports within 3 business days and coordinate a fix and disclosure timeline with the reporter.
