# Security Policy

## Supported Versions

| Version | Supported |
|---|---|
| 0.1.x | Yes |

## Reporting a Vulnerability

Please report security vulnerabilities privately via GitHub Security Advisories for `Kayd-06/quorumkv` or by emailing `kunaldadlani25@gmail.com`.

Include:
- Affected version / commit SHA
- Steps to reproduce or minimal proof-of-concept
- Potential impact (e.g., crash, unauthorized fault-API access, data corruption)

## Operational Security Notes
- Never enable `--demo-faults` in production environments; it exposes unauthenticated node-kill and network-partition endpoints intended strictly for local demonstrations.
- Bind `--grpc-addr`, `--http-addr`, and `--ui-addr` to private interfaces or place them behind mTLS / a reverse proxy when deploying outside localhost.
