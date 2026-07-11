# Security Policy

## Supported Versions

TPT Locus is pre-1.0. Only the latest `main` branch is supported with security
fixes.

## Reporting a Vulnerability

**Do not report security vulnerabilities through public GitHub issues.**

Instead, email the maintainers at **security@tpt.example** (replace with the
real address before release) with:

- A description of the vulnerability and its impact
- Steps to reproduce or a proof of concept
- Affected versions / commit range

You will receive an acknowledgement within 5 business days. We will keep you
informed of progress and will credit you in the release notes unless you
request anonymity.

## Scope notes

Locus brokers communication between autonomous agents and persists state to
TPT Keystone DB. Of particular sensitivity:

- AuthN/authZ on the gateway (Phase 9) and agent-to-agent trust boundaries.
- Blackboard access control (Phase 5) and Keystone credential handling.
- Any code path that executes external tools or model inference on agent
  behalf (Phase 6).

Please treat credential handling, secret storage, and network trust as
high-priority when filing reports.
