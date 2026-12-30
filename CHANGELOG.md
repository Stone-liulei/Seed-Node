# Changelog

All notable public changes to Seed Node G1 are recorded here. Dates are UTC calendar dates.

## [0.1.0-public-rc1] — 2026-12-30

First public research release candidate. Package metadata version: `0.1.0rc1`.

### Added

- Public English documentation: `README.md`, `ARCHITECTURE.md`, `EXPERIMENTS.md`, `LIMITATIONS.md`, `CONTRIBUTING.md`, `SECURITY.md`, `CHANGELOG.md`.
- Apache License 2.0 (`LICENSE`), Copyright 2026 Liulei.
- Release-safe defaults in `mve05`/`mve06`: model key and older node home derive from the current user's home directory, with `SEED_MODEL_KEY_FILE` override for the key.
- `tests/test_release_paths.py`: 4 release tests covering home-derived defaults, key override, and absence of developer-machine paths in public files.
- GitHub Actions workflow for Windows + Python 3.12 deterministic tests.
- `release-manifest.json` with the exact release file set and SHA-256 digests.

### Changed

- Version metadata: `0.1.0` → `0.1.0rc1` (release label `0.1.0-public-rc1`).
- `.gitignore` extended for node homes, runtime queues, local databases, keys, logs, and acceptance runs.
- README replaced: the previous skeleton-only README was outdated and contained a developer-specific Python path; the new README describes the actual current entry points and limitations.

### Carried forward from the audited snapshot

- Foundation: Process, ProcessState, Mechanism, Relation, Input, Event, Memory, SQLite schema v2, RuntimeFacade, CognitionService.
- Runtime shells: `node_runtime`, MVE-06 node, and the integrated `g1_node` entry.
- Experimental work: MVE-01..MVE-10, G-01 atomic learning fix, I1 compute-learning integration, and I2 policy/real-semantic path. These experiments do not imply that every experimental module is integrated into `g1_node`.
- 421 deterministic tests from the audited snapshot; this release candidate adds 4 release-path tests for **425 total**, all passing in local Windows + Python 3.12 validation. The GitHub Actions workflow is configured but has not yet been verified by a remote run.

### Known limitations

- **G1 not accepted**; E1 not demonstrated; E2/E3/E4 partial; MVE-02/03 not integrated into `g1_node`; MVE-10 module not imported by `g1_node`.
- Real semantic evidence consists of one observed default-prompt model call. Historical model-call counts are based on application records and have not been independently reconciled against provider billing records.
- No real external action/tool/grant system; Windows-only runtime; source-only delivery (no pip install).
- No concurrency/OS-crash/power-loss guarantees; G-01 and F-1 have narrow declared scopes.
- `acceptance/windows/`/Task C excluded and not accepted.

### Release status

Prepared for **Human Owner release review**.
The repository may be staged on GitHub as a private repository.
No public visibility change or formal GitHub Release has been authorized.
See [LIMITATIONS.md](LIMITATIONS.md) and the release remediation record.
