# Build, CI/CD, and Quality Engineering — EricksonLopez.DistributedLock

> **Formal Technical Specification of Continuous Integration, Automated Quality Gates, Mutation Testing, and Release Pipelines**  
> **Version**: 2.0.0 | **Ecosystem**: `EricksonLopez.*` | **Target Runtime**: .NET 10.0 LTS (`net10.0`)

---

## 1. Overview & Pipeline Philosophy

The `EricksonLopez.DistributedLock` engineering pipeline operates under a zero-tolerance policy for compiler warnings, architectural regression, code coverage decline, and mutation survival. Every commit and pull request must satisfy rigorous static, architectural, dynamic, and native compilation quality gates before integration or release.

```mermaid
graph TD
    Trigger["Code Change / Git Push / PR"] --> FastChecks

    subgraph Phase1["Stage 1: Fast Checks (< 60s)"]
        FastChecks["Format Verification (dotnet format)"]
        ArchTests["Architecture Tests (System.Reflection)"]
        RepoCompliance["Repository Compliance Verifier (verify-compliance.ps1)"]
    end

    FastChecks --> MatrixBuild

    subgraph Phase2["Stage 2: Build & Verification Matrix"]
        MatrixBuild["Build Solution (.NET 10 LTS, Release)"]
        UnitTests["Execute Unit & Integration Tests (Coverlet XPlat)"]
        SonarScan["SonarCloud Analysis (SONAR_TOKEN)"]
        CoverageReport["Codecov Upload (CODECOV_TOKEN)"]
        AotSmoke["Native AOT Smoke Test (linux-x64 and win-x64)"]
        PackValidation["NuGet Pack Validation (8 nupkg + 8 snupkg)"]
    end

    MatrixBuild --> UnitTests
    UnitTests --> SonarScan
    UnitTests --> CoverageReport
    FastChecks --> AotSmoke
    UnitTests --> PackValidation
    AotSmoke --> PackValidation

    subgraph Phase3["Stage 3: Deferred Mutation Audit (Schedule / Dispatch / Release)"]
        StrykerMatrix["Stryker.NET Matrix (Abstractions + 7 Providers)"]
        StrykerGate["Break-at 95% Mutation Threshold"]
    end

    subgraph Phase4["Stage 4: Release Pipeline (Tags: v*.*.* / Release Please)"]
        MutationCheck["Verify Mutation Gate Status (verify-mutation-gate.js)"]
        SNKRestore["Verify Standard 2A Keypair (EricksonLopez.snk, PublicSign=false)"]
        ReleasePack["Pack Release Artifacts (8 nupkg + 8 snupkg)"]
        Sigstore["Sigstore Provenance Attestation"]
        NuGetPush["Push to NuGet Gallery (OIDC NuGet/login)"]
    end

    PackValidation -.-> Phase4
    Phase3 -.-> MutationCheck
```

---

## 2. GitHub Actions Workflows

The repository defines six workflow definitions located in `.github/workflows/`:

### 1. `ci.yml` — Continuous Integration & Quality Gates
- **Trigger**:
  - `push` to branches `["main", "develop"]`
  - `pull_request` against branches `["main", "develop"]`
- **Concurrency**: Grouped by workflow and git ref (`cancel-in-progress: true`).
- **Jobs**:
  1. **`fast-checks`** (Runs on `ubuntu-latest`):
     - Sets up `.NET SDK 10.0.x`.
     - `dotnet format --verify-no-changes`: Validates formatting and code style conventions.
     - `dotnet test tests/EricksonLopez.DistributedLock.ArchitectureTests/... --framework net10.0`: Validates zero obsolete APIs, one type per file, kebab-case naming, and package segregation.
     - `pwsh ./scripts/verify-compliance.ps1`: Asserts license headers, package project URLs, and internal markdown link validity.
  2. **`build-and-test`** (Depends on `fast-checks`):
     - Installs JDK 17 (`zulu`) and `dotnet-sonarscanner` (`9.2.1`), and restores `EricksonLopez.DistributedLock.slnx`.
     - Begins SonarCloud analysis (`ericksonlopezf_dotnet-distributedlock`) when `secrets.SONAR_TOKEN` is present.
     - `dotnet build EricksonLopez.DistributedLock.slnx -c Release --no-restore` (`TreatWarningsAsErrors=true` in `Directory.Build.props`).
     - Executes unit/architecture tests with OpenCover/Cobertura coverage (`--filter "FullyQualifiedName!~IntegrationTests"`) and Docker-backed `IntegrationTests` (`ELDL_REQUIRE_DOCKER=1`).
     - Completes SonarCloud analysis and uploads coverage to Codecov using `codecov/codecov-action@303a32d7a59b442fa8d48b6a1cc6825c09c847a5 # v7.1.1` (`secrets.CODECOV_TOKEN`, `continue-on-error: true`).
  3. **`aot-smoke-test`** (Depends on `fast-checks`):
     - `dotnet publish tests/EricksonLopez.DistributedLock.AotSmokeTest/EricksonLopez.DistributedLock.AotSmokeTest.csproj -c Release -r linux-x64 /p:PublishAot=true /warnaserror` and executes the compiled binary.
  4. **`pack-validation`** (Depends on `build-and-test`, `aot-smoke-test`):
     - `dotnet pack EricksonLopez.DistributedLock.slnx -c Release --no-restore -o ./artifacts` and asserts `8` `.nupkg` and `8` `.snupkg` artifacts exist.

### 2. `aot-smoke-test.yml` — Cross-OS Native AOT Matrix
- **Trigger**: `push` (`main`), `pull_request` (code/build path filter), and `workflow_dispatch`.
- **Jobs**: Runs `dotnet publish ... /p:PublishAot=true /p:EnableSourceLink=false` and executes the native binary on both `ubuntu-latest` (`linux-x64`) and `windows-latest` (`win-x64`).

### 3. `repo-compliance.yml` — Repository Compliance & Quality Gate
- **Trigger**: `push` (`main`), `pull_request` (`main`), `workflow_dispatch`.
- **Jobs**: Runs `./scripts/verify-compliance.ps1`, `dotnet restore`, `dotnet build -c Release`, `dotnet test --filter "FullyQualifiedName!~IntegrationTests"`, and `dotnet pack -c Release -o artifacts/`.

### 4. `mutation-testing.yml` — Mutation Resilience (Stryker.NET)
- **Trigger**:
  - `workflow_dispatch` (inputs: `mutation-level` [`Basic`/`Standard`/`Advanced`], `run-all`)
  - `schedule`: Weekly Monday at `04:00 UTC` (`0 4 * * 1`)
  - `workflow_call` (invoked conditionally by `publish.yml`)
- **Jobs**:
  1. **`detect-changes`**: Executes `./scripts/detect-affected-projects.ps1` across all 8 production configs (`stryker-config.json` plus the 7 dialect configs).
  2. **`mutation-test`**: Builds Release with Standard 2A strong naming (`EricksonLopez.snk`, `<PublicSign>false</PublicSign>`, disabled only under `STRYKER_MUTATION_RUN=true` to avoid `CS7027`), installs `dotnet-stryker` `4.14.0`, runs `dotnet stryker`, and records summary JSONs via `scripts/record-stryker-result.js`.
  3. **`mutation-gate-summary`**: Aggregates killed/total mutants, publishes `mutation-testing/stryker` commit status, and updates the `README.md` Mutation Score badge on `main` when all 8 packages pass.

### 5. `release-please.yml` — Automated Versioning & Release PRs
- **Trigger**: `push` to `main`.
- **Jobs**: Runs `googleapis/release-please-action@5c625bfb5d1ff62eadeeb3772007f7f66fdcf071 # v4.4.1` against `.release-please-config.json` / `.release-please-manifest.json` (`skip-changelog` enabled; `CHANGELOG.md` maintained manually) and triggers `publish.yml` via `workflow_dispatch` when a release is created.

### 6. `publish.yml` — Automated NuGet Release
- **Trigger**: `push` of tags matching `v*.*.*` and `workflow_dispatch` (optional `version` input).
- **Jobs**:
  1. **`mutation-gate-check`**: Executes `scripts/verify-mutation-gate.js` via `actions/github-script@3a2844b7e9c422d3c10d287c895573f7108da1b3 # v9.0.0` to verify `mutation-testing/stryker` gate freshness and zero `src/` drift.
  2. **`stryker-gate`**: Conditionally invokes `mutation-testing.yml` (`Standard`, `run-all: true`) if fresh mutation evidence is missing.
  3. **`publish`**:
     - Verifies the committed Standard 2A Strong Name full `PRIVATEKEYBLOB` keypair `EricksonLopez.snk` (`Length >= 596`, `0x07 0x02`, `<PublicSign>false</PublicSign>`, `PublicKeyToken=f3a287785b2818a1`).
     - Runs `./scripts/verify-compliance.ps1`, builds Release, runs unit and Docker integration tests (`ELDL_REQUIRE_DOCKER=1`), uploads coverage to Codecov, and packs all 8 `.nupkg` / `.snupkg` artifacts.
     - Generates Sigstore build provenance attestation (`actions/attest-build-provenance@4d101475d8b20a2381f78447822ac1eab6504dd8 # v4.2.2`).
     - Authenticates to NuGet.org via **NuGet Trusted Publishing (OIDC)** (`NuGet/login@8d196754b4036150537f80ac539e15c2f1028841 # v1.2.0`, `user: ericksonlopezf`) without static NuGet API keys, pushes with `--skip-duplicate`, and creates a GitHub Release on tag pushes (`softprops/action-gh-release@b8fc24e13ab96efed5a0dd7ec0e96411a26065e3 # v3.1.0`).

---

## 3. Required Pipeline Secrets

| Secret Name | Consuming Workflow | Purpose |
|---|---|---|
| `SONAR_TOKEN` | `ci.yml` | SonarCloud analysis token (`ericksonlopezf_dotnet-distributedlock`). |
| `CODECOV_TOKEN` | `ci.yml`, `publish.yml` | Authentication token for uploading Cobertura/OpenCover coverage reports to Codecov. |
| `GITHUB_TOKEN` | `ci.yml`, `mutation-testing.yml`, `release-please.yml` | Default GitHub Actions token for status checks, PR automation, and SonarCloud integration. |

> **Supply Chain Note**: NuGet publishing uses **NuGet Trusted Publishing (OIDC)** via `NuGet/login@8d196754b4036150537f80ac539e15c2f1028841 # v1.2.0` (`id-token: write`) rather than long-lived static `NUGET_API_KEY` secrets, and strong-name signing uses Standard 2A (committed 596-byte `EricksonLopez.snk` with zero `SNK_KEY` secret).

---

## 4. Quality Gate Standards

### Code Coverage Policy
- Unit test execution collects OpenCover/Cobertura coverage reports using `coverlet.collector` (`10.1.1`).
- `.codecov.yml` enforces a `80%` minimum project and patch target (`threshold: 1%`, `require_ci_to_pass: true`).

### Mutation Testing Policy (Stryker.NET)
- Thresholds configured across all 8 projects in `src/` (`stryker-config.json` and the 7 `stryker-<dialect>-config.json` files):
  - **High**: `100%`
  - **Low**: `98%`
  - **Break**: `95%`
- Concurrency pinned to `2` (`concurrency: 2`) to maintain deterministic test execution.
- Anti-gaming blacklist strictly enforced by `scripts/verify-compliance.ps1` (prohibits ignoring guard clauses or error handling methods).

### Static Analysis & Compiler Invariants
- `TreatWarningsAsErrors=true`: Zero compiler warnings tolerated in Release builds (`CS1591 = 0` for XML documentation).
- `AnalysisLevel=10.0-recommended` and `LangVersion=14.0`: Modern Roslyn analyzers and C# 14 semantics pinned for `.NET 10 LTS` (`global.json` `10.0.100`).
- `ImplicitUsings=disable`: Enforces solution-wide explicit namespace imports.
- `IsAotCompatible=true` & `EnableTrimAnalyzer=true`: Immediate build failure if trimmable reflection is introduced in `src/`.
- `NuGetAudit=true` (`NuGetAuditMode=all`, `NuGetAuditLevel=low`): Continuous dependency vulnerability scanning alongside weekly Dependabot checks.
