# Security Policy — EricksonLopez.DistributedLock

## Supported Versions

We provide security patches, CVE mitigations, and critical vulnerability updates for the following active target framework versions:

| Framework | Supported | Notes |
|:---:|:---:|---|
| .NET 10.0 (`net10.0`) | :white_check_mark: Yes | Active Modern LTS Target (`v2.0.x`) |
| < .NET 10.0 | :x: No | Superseded by Pure `.NET 10.0 LTS` baseline in `v2.0.0` |

---

## Reporting a Vulnerability

Security and integrity are paramount for foundational distributed systems infrastructure. If you identify a potential security vulnerability, privilege escalation vector, timing attack in lock state derivation, connection pool leakage, or race condition flaw within `EricksonLopez.DistributedLock`, please report it responsibly.

### Disclosure Guidelines

1. **Do not create a public issue or discussion** on GitHub.
2. Send an email with complete details to:
   - **Direct Contact**: [ericksonlopezf@gmail.com](mailto:ericksonlopezf@gmail.com)
3. Please include:
   - Specific package name(s) and version(s) affected.
   - Detailed step-by-step reproduction steps or a minimal working proof of concept (PoC).
   - Expected vs. actual behavior and potential exploit vector impact.
   - Any proposed remediation or pull request patch.

### Response Timeline

- **Initial Acknowledgment**: Within 24 hours.
- **Triage and Impact Assessment**: Within 48 hours.
- **Remediation & Patch Release**: Within 7 business days for critical vulnerabilities, accompanied by a coordinated disclosure announcement and security advisory.

---

## Supply Chain Security

To ensure downstream consumers can trust binary artifacts published by this repository:

1. **Dual Strong-Name Signing**: Local/PR builds use `<PublicSign>true</PublicSign>` with the public `.snk` blob (`EricksonLopez.snk`), while official release builds in `publish.yml` restore the full RSA private key from `secrets.SNK_KEY` (`PublicSign=false`).
2. **NuGet Trusted Publishing (OIDC)**: Official releases authenticate to [NuGet.org](https://www.nuget.org/packages?q=EricksonLopez.DistributedLock) via OpenID Connect (`NuGet/login`) with `--skip-duplicate`, eliminating long-lived static NuGet API keys.
3. **Sigstore Build Provenance Attestation**: Release workflows generate SLSA build provenance attestations (`actions/attest-build-provenance`) verifiable via `gh attestation verify`.
4. **SourceLink & Dependency Auditing**: All packages embed SourceLink metadata (`Microsoft.SourceLink.GitHub`, `.snupkg`) and compile with `<NuGetAudit>true</NuGetAudit>`, `<NuGetAuditMode>all</NuGetAuditMode>`, and `<NuGetAuditLevel>low</NuGetAuditLevel>`.

---

## Known Security Boundaries

- **Session Advisory Locks & Connection Poolers**: Session-level locks (`pg_advisory_lock`) are bound to the backend database process (`backend_pid`). Multiplexing through connection poolers (PgBouncer, ProxySQL) in `pool_mode = transaction` is an insecure operational boundary that can leak or orphan locks. Always use transaction-bound locks (`TryAcquireInTransactionAsync`) or dedicated session-mode connection pools.
- **Resource Key Injections**: Resource identifier keys are mathematically converted into signed 64-bit integers via SHA-256 (`PostgresDistributedLockProvider.GenerateLockId`) or parameterized as database command parameters (`@LockId`, `@ResourceKey`), eliminating SQL injection vectors across all dialect providers.
