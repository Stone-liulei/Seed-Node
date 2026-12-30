# Contributing

Seed Node is an experimental research project. Contributions are welcome when they stay within the research scope and respect its evidence and data-handling rules.

## 1. Project Status

- This is release candidate `0.1.0-public-rc1`; **G1 is not accepted**, and the project is not production-ready.
- The deterministic test suite runs on **Windows 10/11 + Python 3.12** with no third-party dependencies.
- The public source is a **source checkout**, not an installed package; `pip install .` is not supported in this release candidate.
- The current integrated entry is `seednode.g1_node`. MVE-01..10 are experiments; MVE-02/03 and the `mve10` module are not integrated into `g1_node`.

Read [ARCHITECTURE.md](ARCHITECTURE.md), [EXPERIMENTS.md](EXPERIMENTS.md), and [LIMITATIONS.md](LIMITATIONS.md) before proposing architectural changes.

## 2. Development Environment

- Windows 10 or 11, 64-bit.
- CPython 3.12.x (validated with 3.12.14).
- PowerShell is used in examples; other shells are fine if the equivalent Python interpreter commands are used.
- No API key, network, database server, or third-party package is required for tests.

From the repository root:

```powershell
py -3.12 -m venv .venv
.\.venv\Scripts\python.exe -m unittest discover -s tests -v
```

The repository is source-only: run commands from the checkout root. Do not use the project `.venv` for installing unrelated global packages, and do not commit `.venv/`.

## 3. Installation / Setup

There is nothing to pip-install. The tests and node entry points import the local `seednode` package from the repository root. Create a virtual environment only to isolate the Python interpreter:

```powershell
py -3.12 -m venv .venv
.\.venv\Scripts\python.exe -m unittest tests.test_release_paths -v
```

If your environment requires an explicit Python path, use your installed Python 3.12 executable instead of `py -3.12`.

## 4. Running Tests

Before opening a pull request, run the full suite:

```powershell
.\.venv\Scripts\python.exe -m unittest discover -s tests -v
```

- The audited pre-remediation baseline had 421 tests; the release candidate has **425** including 4 release-path tests.
- Use `PYTHONDONTWRITEBYTECODE=1` if you want to avoid `.pyc` files.
- Tests use temporary DBs/homes and must never touch `var/seednode.db` or another real database.
- The suite makes **no real model calls**; model-protocol tests use local mocks/fakes. Do not add a test that calls a paid model.
- Existing tests must not be deleted or weakened to obtain a passing run. If a test is wrong, explain the defect and the minimal correction with evidence.

Useful targeted commands:

```powershell
.\.venv\Scripts\python.exe -m unittest tests.test_mve09 -v
.\.venv\Scripts\python.exe -m unittest tests.test_g1_node -v
.\.venv\Scripts\python.exe -m unittest tests.test_mve10 -v
.\.venv\Scripts\python.exe -m unittest tests.test_release_paths -v
```

## 5. Code Conventions

- Python 3.12; standard library only for runtime code. Do not add third-party dependencies without a clear proposal and review.
- Preserve the existing Process/State/Event/Memory model and the `RuntimeFacade`/`SQLiteStore` foundation unless a contribution demonstrates a concrete need for change. Architectural changes must include a clear problem statement, a minimal proposal, and deterministic tests.
- Small modules and functions; preserve explicit error handling and fail-closed behavior.
- No hidden result fabrication: missing capability/info/invalid input must produce an explicit error or missing state, not a substituted success value.
- Keep experiment code isolated. Do not wire experimental behavior into `g1_node` without tests and documentation of the integration boundary.
- Preserve existing event/memory naming and state namespaces; if a schema change is truly necessary, discuss it first (there is no migration for unnecessary fields; schema changes are not part of ordinary contributions).
- Do not add promoted promotional claims, “production ready”, “fully autonomous”, or “G1 accepted” language.
- Keep public documentation in English; do not mix language blocks in one document.

## 6. Issue Submission

Open an issue for:

- a reproducible bug with expected vs actual behaviour;
- a documentation/reproduction problem;
- a proposal for a small, falsifiable experiment or test;
- a security concern — **only if non-sensitive**; otherwise use [SECURITY.md](SECURITY.md) privately.

Include:

- environment (Windows version, Python 3.12.x);
- exact command(s), exit code, and sanitized stdin/stdout/stderr;
- the relevant source/test paths and, if safe, a minimal synthetic reproduction;
- whether any real model or external service was involved (normally it should not be for a bug report).

Do not paste keys, tokens, private paths, real database rows, personal data, or internal audit/evidence material into an issue.

## 7. Bug Reports

A good bug report states:

1. What you ran and what you expected.
2. What happened instead (error, wrong state, flaky behaviour).
3. The smallest temp DB/home setup that reproduces it.
4. Whether it is deterministic or intermittent; if intermittent, how many times it was observed.
5. Any relevant `status`/event IDs, but **redact personal data and credentials**.

Never send a real database or a real model-call transcript containing private content.

## 8. Pull Request Process

1. Open a small, focused pull request (or draft PR) with a clear description and the problem it solves.
2. Keep code, tests, and docs in the same change when behaviour changes.
3. State which tests you ran, the exact command, test count, and result.
4. Include a risk note: what could break and what was not tested.
5. A maintainer reviews for scope, factual claims, test quality, and sensitive-data hygiene.
6. Do not include unrelated formatting/refactors, generated evidence, or internal reports.
7. Do not independently change repository visibility, create release tags, or publish GitHub Releases. Public visibility changes and release actions require explicit authorization from the Human Owner.

This project does not use a complex approval hierarchy. Review focuses on correctness, reproducibility, and keeping public claims honest.

## 9. Testing Requirements

- Add deterministic tests for new behaviour; no real model/network/key in the default test suite.
- Preserve or extend the existing failure/control cases: missing capability/info, invalid input, reset/no-feedback, failed replacement, rollback, restart.
- Tests must use external temporary paths (`tempfile`) and explicit `--home`/`--db`; assert that real `var/` data is not touched.
- For `g1_node`/CLI changes, include a subprocess integration test with a temporary external home.
- For path/default changes, include a release-path test proving home-derived defaults and no developer-machine absolute literals.
- If the total test count changes, state the old and new counts and why.

## 10. Database and Sensitive Data Rules

**Never commit or upload:**

- API keys, tokens, passwords, `.env` files, private keys, or credentials of any kind;
- real SQLite databases, backups, WAL/SHM files, `var/` contents, node homes, runtime logs, queues, or evidence generated from real runs;
- personal absolute paths, usernames, hostnames, machine configuration, or internal audit/agent/planning documents;
- unredacted model prompts/responses or provider usage records containing private content.

Use synthetic inputs and fresh temporary DBs/homes. The default key path is `Path.home()/.seed-node/model.key` (outside the repository); use `SEED_MODEL_KEY_FILE` for a local override. Never print key values. If you suspect a secret was committed, follow [SECURITY.md](SECURITY.md) and do not repeat it in public discussion.

## 11. Public Release Boundary

The public repository includes source, tests, public docs, Apache-2.0 license, release config, and CI configuration. It excludes `acceptance/windows/`, `.venv/`, `var/`, `.pyc`, caches, logs, databases, keys, and internal audit/evidence/planning material. Keep it that way in contributions.

By contributing, you confirm that you have the right to submit the contribution and that it is compatible with the project's Apache-2.0 license. Do not copy third-party code/assets without compatible licensing and attribution.
