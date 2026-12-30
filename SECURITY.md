# Security Policy

Seed Node G1 is an experimental research prototype. It has not been production-hardened and has not undergone a production security audit. This policy describes how to report security concerns and what boundaries to expect in release candidate `0.1.0-public-rc1`.

## 1. Supported Versions

| Version | Supported |
|---|---|
| `0.1.0-public-rc1` / package `0.1.0rc1` | Security reports accepted for review on a best-effort basis for this research candidate |
| Earlier experimental snapshots (`0.1.0` pre-release, MVE snapshots) | Not supported |
| Future versions | Not covered until announced |

There is no production support, SLA, or guaranteed response time. This is a research candidate, not a funded security-maintained product.

## 2. Security Reporting Policy

**Do not open a public issue for an unpatched vulnerability or for any report containing secrets or private data.**

Preferred reporting paths:

1. **GitHub Security Advisories** — use the repository's private vulnerability reporting / Security Advisories feature: `https://github.com/Stone-liulei/seed-node/security/advisories` (if enabled for the repository).
2. If private advisories are unavailable, contact the project maintainer privately through the GitHub repository (for example, a direct message to the maintainer account associated with the repository). Do not guess or invent a security email address; no dedicated security email is published here.

Please include:

- affected release/version and operating system (Windows version, Python 3.12.x);
- a concise description of the issue and potential impact;
- minimal reproduction steps using **synthetic** data and temporary DBs/homes;
- whether the issue is deterministic or intermittent;
- any suggested mitigation.

Do not include real API keys, real database contents, personal paths, or third-party private data in the report. Redact logs.

## 3. Vulnerability Disclosure

- Report privately first. Give the maintainer a reasonable opportunity to investigate and respond before any public disclosure.
- Do not test against other people's systems, real API accounts, or real data. Use only temporary DBs, synthetic inputs, and your own local environment.
- If the issue is in a third-party dependency or provider (for example, DeepSeek API), also follow that provider's security process; this project does not control their service.
- After a fix is available, coordinate disclosure with the maintainer. There is no bug-bounty program or paid reward.
- Reports about missing production features, known experimental limitations, or the G1 status are not security vulnerabilities; see [LIMITATIONS.md](LIMITATIONS.md).

## 4. Sensitive Data Handling

- **Never commit or share** real SQLite databases (`var/seednode.db`, backups, WAL/SHM), node homes (`node.db`, `control/`), runtime logs, outbox/inbox data from real use, `.venv/`, `.pyc`, or evidence directories.
- Tests and demos must use fresh temporary databases and explicit external `--home`/`--db` paths. Do not run them against a real node home or `var/`.
- The public repository excludes internal audit reports, raw evidence, real model-call ledgers, billing data, and personal paths.
- If you find a leaked secret or personal data in the repository, report it privately as above. Do not copy the value into an issue.
- Treat model prompts/responses as potentially sensitive if they contain user content; do not publish raw transcripts without permission and redaction.

## 5. Credential Management

- Default model key location: `Path.home()/.seed-node/model.key` — outside the repository. Override with `SEED_MODEL_KEY_FILE`.
- Within `g1_node`, only an explicit semantic prompt request (`--prompt`) constructs and uses the model adapter; compute and policy paths do not read a key or call a model. Other standalone optional model callers include `mve05 demo --mode model` and MVE-06 `ask`.
- Never place API keys, tokens, passwords, or `.env` files in the repository, source, tests, database, events, memories, state, logs, or evidence. Do not print keys; do not commit shell history containing them.
- The repository's test suite uses no real key and no real network/model calls. Dummy test fixtures (for example a labeled dummy key in a local mock test) are not credentials and must not be replaced with a real key.
- Use a dedicated provider key with minimal scope/credit where possible; rotate it if you suspect exposure. The project cannot revoke or manage provider credentials.

## 6. Dependency Security

- The release candidate uses only the Python standard library and local modules; there are no third-party Python runtime dependencies and no vendored code.
- CI uses external GitHub Actions (`actions/checkout`, `actions/setup-python`), which are not project dependencies; review their versions/policies if you rely on the workflow.
- If a future contribution adds a dependency, it needs justification, license compatibility, and review; do not add one silently.
- This project does not provide a dependency vulnerability scanner or automatic patch service. Users are responsible for their Python/OS/runtime environment.
- Real model integrations depend on DeepSeek's API and terms; review that provider's security/privacy practices separately.

## 7. Known Security Boundaries

- **No production authorization/grant system.** The experimental `permissions` fields in `mve.self_model` are descriptive only; they are not an access-control system and do not gate actions. There is no default-deny capability broker.
- **No real external tools/actions.** The experiments use controlled local comparisons, local pure-function capabilities (`add`, `double`), and model choice parsing. There is no general-purpose shell, browser, or arbitrary file-operation capability exposed as a node action. Normal database, queue, and runtime-state writes are still performed locally.
- **Model output is untrusted input.** The semantic path parses strict JSON choice labels and validates options; it is not a general-purpose secure execution path. Do not expose the node as a network service.
- **Local single-node scope.** File-queue processing is single-writer/sequential. Concurrency, multi-client hostile input, and adversarial local users are not a tested security boundary.
- **No production crash/power-loss guarantees.** G-01 covers single-process application-exception rollback for one learning transaction; F-1 covers a transient outbox-read retry. Neither is a crash/concurrency security guarantee.
- **Research evidence and credentials.** Real model calls are optional and require explicit user invocation with provider credentials. The documented default key location is outside the repository. The implementation is not a general-purpose secret-management system; users must not place credentials in prompts, inputs, events, memories, or other application data.
- **No warranty.** This release candidate is provided under Apache License 2.0 on an “AS IS” basis, without warranties or conditions of any kind. See [LICENSE](LICENSE).
