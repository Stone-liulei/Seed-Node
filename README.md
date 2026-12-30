# Seed Node G1

**Release candidate:** `0.1.0-public-rc1` (package metadata version: `0.1.0rc1`)  
**Status:** Experimental research prototype — **not production-ready; G1 is not accepted**  
**License:** Apache License 2.0 — Copyright 2026 Liulei

Seed Node is an experimental AI-node architecture. It studies how a *persistent process* can keep versioned state and memory, receive inputs, make controlled decisions, collect feedback, and change later behavior through durable policy, provider, and self-model state. It is intentionally small: each research question is isolated in an experiment, and the public repository separates what has been demonstrated from what has not.

This is a research codebase, not a general-purpose assistant, an autonomous production agent, or a completed G1 system.

## Project Overview

The repository contains:

- A process-centred foundation: `Process`, `ProcessState`, `Mechanism`, `Relation`, `Input`, `Event`, and `Memory`, persisted in SQLite through a reference `RuntimeFacade`.
- A minimal `Node Runtime` (Windows file lock, runtime instances, heartbeat, safe stop requests).
- A research sequence, **MVE-01 through MVE-10**, that builds small, falsifiable experiments on top of that foundation.
- **G-01**, a single-transaction atomicity repair for the learning path.
- **I1** and **I2**, vertical integration steps that place several experiments behind one node entry, `g1_node`.
- Public documentation of the architecture, experiments, limitations, contribution process, and security policy.

The project is evolving from a foundation and isolated experiments toward an integrated research node. `g1_node` is that integration point. It is **not** the full original G1 architecture and does not make G1 accepted.

## Research Motivation

Many agent systems are organised around a request/response task loop. Seed Node asks a different engineering question:

> Can a node exist as a persistent process with its own durable state and memory, and can feedback durably change how that node behaves later, without the harness replacing the node's decisions?

The work therefore starts with process identity, evented state, and memory, then tests narrowly scoped mechanisms: feedback-driven choice, need formation, active query, policy memory, model-backed semantic choice, capability composition, provider replacement, learning and self-model updates, and multi-round continuity.

The point is not to claim intelligence from a passing test. The point is to make each claim inspectable, bounded, and reproducible.

## Problem Statement

An experimental node needs to answer several distinct engineering questions:

1. **Persistence** — how are process identity, state versions, events, and memories stored and recovered?
2. **Feedback** — how does an observed result change a later decision or strategy?
3. **Active information acquisition** — how can an information gap produce a need and a query?
4. **Capability use** — how are small capabilities represented, acquired, validated, composed, and replaced?
5. **Learning** — how can feedback select a different provider and update a self-model without losing history?
6. **Integration** — can these pieces run inside one independent node process with a queue, lifecycle, and restart continuity?
7. **Honesty** — which parts are implemented, which are only experiments, and which are still not demonstrated?

The repository answers these questions in increasing scope, and records the limits of each answer in [LIMITATIONS.md](LIMITATIONS.md).

## Core Design Philosophy

- **Process before task.** Identity and state belong to a persistent process; a task is an input handled within that process.
- **Append-only evidence.** Events, memories, and state versions make behaviour and changes traceable.
- **Small, falsifiable experiments.** Each MVE has a narrow objective, explicit controls, and its own tests.
- **Feedback changes later behaviour.** A passing experiment must show a later difference caused by stored feedback/history, not just new log lines.
- **No fabricated success.** Missing capabilities, unavailable information, invalid input, and failed validation must not be turned into a successful result.
- **Data and credentials stay outside the repository.** Real databases, logs, personal paths, API keys, and internal audit evidence are not public source.
- **Claims are bounded.** “Experiment passed” is not “G1 accepted”; “G1 not accepted” is part of the public status.

## Current Architecture Overview

The public source can be viewed as four broad, overlapping logical groups. These are organizational groupings, not strict dependency layers. See [ARCHITECTURE.md](ARCHITECTURE.md) for the full mapping.

| Layer | Main source | Purpose |
|---|---|---|
| Foundation / persistence | `seednode/domain/`, `seednode/storage/`, `seednode/runtime.py`, `seednode/cognition*.py` | Process, state, event, memory, cognition integration, SQLite schema and migrations |
| Runtime / node shells | `seednode/node_runtime.py`, `seednode/mve06.py`, `seednode/g1_node.py` | Independent process lifecycle, locks, heartbeats, queues, safe stop, task dispatch |
| Research experiments | `seednode/mve01.py` … `seednode/mve10.py` | Small deterministic and model-backed experiments, plus G-01 atomic learning |
| Model / capability ports | `seednode/ports/`, `seednode/mve05.py`, `seednode/mve07.py`, `seednode/mve08.py` | Model adapter protocol, DeepSeek adapter, local pure-function capabilities and providers |

`g1_node` currently integrates:

- the MVE-06 lifecycle shell (lock, runtime instance, heartbeat, file queue, ready/stopped files);
- MVE-04 policy learning and reset;
- MVE-05/MVE-06 semantic multiple-choice path;
- MVE-08 provider installation and MVE-09 learning/self-model, including G-01 atomic application;
- MVE-01 helper functions for bootstrap, path guards, and validation.

`g1_node` does **not** currently import or integrate `mve02.py`, `mve03.py`, or `mve10.py`. MVE-02/MVE-03 need/active-query behaviour is tested in isolation only. MVE-10 multi-round behaviour is implemented by repeated calls to the MVE-09 task path, not by importing `mve10.py`.

The older `node_runtime.py` and the MVE-06 node remain in the repository for historical and experiment purposes. `g1_node` is the current integrated entry point.

## Verified Experimental Results

The following statements are backed by repository tests and reproducible local runs; details, commands, and controls are in [EXPERIMENTS.md](EXPERIMENTS.md).

- The **full deterministic test suite passes** in a clean copy on Windows with Python 3.12: **425 tests**, all green (421 from the audited baseline plus 4 release-path tests added for B-01).
- Historical release-validation runs recorded **16 deterministic MVE demo invocations** (MVE-01..05, MVE-07..10, including baseline/control arms); these invocations exited with code 0 and no stderr output. This historical count is not the number of invocations in the current reproduction examples.
- **G-01** verifies that a learning application is one SQLite transaction: injected failures after the learning event, provider replacement, or self-model update roll back the whole learning application. This is single-process, application-exception scope only.
- **I1** runs a real independent OS process (`g1_node`) with the MVE-06 lifecycle and the compute-learning path. A five-ask sequence produced `values=[14,14,23,23,22]`, `learned=[false,true,false,true,false]`, and self-model revisions `1→2→3`; after restart, the same process identity continued and a sixth ask produced 22/satisfied.
- **I2** adds policy learning (`alpha` default-first → retry → learned `beta` → `beta` chosen via policy memory → reset → default-first) and one real DeepSeek semantic multiple-choice request through `g1_node`: `beta`, satisfied, usage 71 prompt + 5 completion tokens, 735.451 ms. That is **one default-prompt observation**, not semantic generalisation evidence.
- F-1 (a transient unreadable outbox causing `ask` to exit 1 while the task had succeeded) is covered by an outbox-read retry test. The root cause of the original transient failure was not proven.

**Not verified / not claimed:** G1 acceptance; E1 feedback-to-active-perception as a complete experiment; real external action, tools, or permission grants; production reliability; concurrency/crash/power-loss safety; cross-platform runtime behaviour. See [LIMITATIONS.md](LIMITATIONS.md).

## Current Project Status

**G1 is NOT ACCEPTED.** The public status is:

- The audited baseline (before remediation) had **421** deterministic tests passing; this release candidate validates **425** after the B-01 release-path tests.
- MVE-01..10, G-01, I1, and I2 are experimental results, not a G1 acceptance result.
- G1 readiness remains: E1 not demonstrated; E2/E3/E4 partial; R1–R10 not fully demonstrated (notably R5 long-wait heartbeat and R9 “keeps running after harness exit” were not formally verified).
- The main integrated entry is `g1_node`; it is a research prototype.
- The repository is delivered as a **source checkout**, not a PyPI package. No third-party Python dependencies are required.

## System Requirements

- **OS:** Windows 10 or Windows 11 (64-bit). The runtime uses Windows file-lock/`msvcrt` semantics. Linux and macOS were not validated for this release candidate.
- **Python:** 3.12.x (tested with CPython 3.12.14). Other versions are not supported for this release candidate.
- **Dependencies:** none. Python standard library only. No GPU, external database server, network, or API key is needed for the deterministic tests.
- **Disk:** a few MB for source and a temporary external home directory for node runs.

## Installation

This release candidate uses a **source-only** delivery. It is not published on PyPI and does not define a build backend. `pip install .` is not a supported or verified installation path; do not expect it to work offline. No third-party dependencies need to be installed.

From a checkout:

```powershell
# Run from the repository root. Use any Python 3.12 interpreter available.
py -3.12 -m venv .venv
.\.venv\Scripts\python.exe -m unittest discover -s tests -v
```

If `py -3.12` is not available, replace it with your Python 3.12 executable (for example `python`). The repository does not require `pip install` or `setuptools`.

The source-only boundary is deliberate: this release candidate prioritises a reproducible checkout over packaging. See [LIMITATIONS.md](LIMITATIONS.md).

## Running Seed Node

There are two node shells. Use `g1_node` for the integrated research node; `mve06` and `node_runtime` are documented in [EXPERIMENTS.md](EXPERIMENTS.md) and [ARCHITECTURE.md](ARCHITECTURE.md).

A `g1_node` home must be an **explicit directory outside the repository** (for example under `%TEMP%`). Do not put node homes inside the checkout or in the real `var/` database directory.

Terminal A — start the node:

```powershell
$g1Home = Join-Path $env:TEMP "seed-node-g1-home"
.\.venv\Scripts\python.exe -m seednode.g1_node start --home $g1Home
```

Keep Terminal A open. In Terminal B:

```powershell
$g1Home = Join-Path $env:TEMP "seed-node-g1-home"

# Compute task: values are produced by the active add/transform providers.
.\.venv\Scripts\python.exe -m seednode.g1_node ask --home $g1Home --a 3 --b 4 --expected 14
.\.venv\Scripts\python.exe -m seednode.g1_node ask --home $g1Home --a 3 --b 4 --expected 15
.\.venv\Scripts\python.exe -m seednode.g1_node status --home $g1Home
.\.venv\Scripts\python.exe -m seednode.g1_node stop --home $g1Home
```

`stop` requests a graceful shutdown and waits for the same run to write `stopped.json`. The next `start` with the same home reuses the same process identity and stored state with a new run id.

## `g1_node` Usage

`g1_node` accepts four request families over its file queue. The `ask` CLI writes one inbox JSON and waits for the corresponding outbox JSON; it does not open the node database or call the model itself.

### Compute task (`double_sum`)

The task evaluates `add(a, b)` then the currently active `transform` provider. `expected_target` is a declared expectation, not an answer hidden from the node. A mismatch produces `retry`; a feedback-driven learning step may replace the provider when a validated alternative matches the expectation on that input.

```powershell
.\.venv\Scripts\python.exe -m seednode.g1_node ask --home $g1Home --a 3 --b 4 --expected 14
# value 14, satisfied; no learning, self-model revision 1

.\.venv\Scripts\python.exe -m seednode.g1_node ask --home $g1Home --a 3 --b 4 --expected 15
# value 14, retry; learns double_inc_v2 for the next task, self-model revision 2

.\.venv\Scripts\python.exe -m seednode.g1_node ask --home $g1Home --a 3 --b 4 --expected 15
# value 15, satisfied
```

Use `--no-learn` to record a retry without applying learning.

### Policy task (`policy_choice` / `policy_reset`)

An `ask` with `--options` and `--target` but **no** `--prompt` sends a policy task. The first trial defaults to the first option; retry feedback can persist a policy memory. `--no-learn-policy` disables policy persistence for that trial. Restarting the node preserves the policy; `--reset-policy` supersedes it.

```powershell
.\.venv\Scripts\python.exe -m seednode.g1_node ask --home $g1Home --options "alpha,beta" --target beta
# alpha, default_first, retry; policy learned (beta)

.\.venv\Scripts\python.exe -m seednode.g1_node ask --home $g1Home --options "alpha,beta" --target beta
# beta, policy_memory, satisfied

.\.venv\Scripts\python.exe -m seednode.g1_node ask --home $g1Home --reset-policy
.\.venv\Scripts\python.exe -m seednode.g1_node ask --home $g1Home --options "alpha,beta" --target beta --no-learn-policy
# alpha, default_first, retry; no new policy
```

### Semantic multiple-choice task (`--prompt`)

A request with a non-empty `--prompt`, `--options`, and `--target` uses the MVE-05/MVE-06 path: the node calls the configured model adapter and parses a strict JSON choice. **Within `g1_node`, this is the only request path that can read a model key or make a network/model call.** Other standalone experiment modules, including MVE-05 and MVE-06, have their own model-call paths. It is optional; deterministic tests do not use it.

```powershell
.\.venv\Scripts\python.exe -m seednode.g1_node ask --home $g1Home `
  --prompt "The Sun is usually which colour? Options: alpha=red; beta=yellow; gamma=blue. Return JSON." `
  --options "alpha,beta,gamma" --target beta
```

Model configuration:

- Default key file: `Path.home()/.seed-node/model.key` (outside the repository).
- Override with `SEED_MODEL_KEY_FILE=<path>` or a constructor/CLI-key parameter where supported.
- Defaults: provider `deepseek`, model `deepseek-chat`; the observed API response model in the recorded run was `deepseek-flash`.
- Do not put keys in the repository, database, evidence files, or shell history you intend to share.
- A semantic request may incur provider charges. No real model call is made by the test suite.

`g1_node` error responses are JSON envelopes with `status: "error"` and no fabricated `result`. Unknown or mixed requests are rejected on the node side before writing task state.

### Status and stop

`status` is read-only: it reports the latest runtime, process id, state version, provider slots, self-model revision/last learning, policy state, queue counts, and recovery summary. `stop` writes `control/stop` and waits for the matching run's stopped record.

## Testing

All tests are deterministic and use temporary databases/homes. They do not require a real model, API key, or network. They do expect Windows and Python 3.12.

```powershell
# From repository root, using the interpreter created above
.\.venv\Scripts\python.exe -m unittest discover -s tests -v
```

The suite includes:

- foundation and persistence tests (`test_storage.py`, `test_runtime.py`, `test_cognition*.py`, `test_node_runtime.py`, `test_local_minimal_processor.py`);
- MVE experiment tests (`test_mve01.py` … `test_mve10.py`);
- the integrated node tests (`test_g1_node.py`);
- release-path tests (`test_release_paths.py`) checking home-derived defaults, environment override, and absence of developer-machine paths.

The audited pre-remediation baseline had 421 tests; this candidate has **425** after adding 4 B-01 tests. No existing test was deleted or weakened. The exact count is printed by unittest at the end of a run.

Some tests start real subprocesses and use a `g1_node`/`mve06` temp home; they are slower than pure unit tests. The suite also uses local loopback mocks for model-protocol tests. It never calls a paid service by default.

## Experiment Reproduction

The MVE modules provide experiment-specific CLI entry points. Deterministic demo commands are available for the experiments listed in [EXPERIMENTS.md](EXPERIMENTS.md). MVE-06 provides node lifecycle and request commands rather than a `demo` command. Use a **fresh temporary DB path outside the repository** for database-backed demonstrations. For example:

```powershell
$tmp = Join-Path $env:TEMP ("seed-node-demo-" + [guid]::NewGuid().ToString("N"))
New-Item -ItemType Directory -Path $tmp | Out-Null
.\.venv\Scripts\python.exe -m seednode.mve07 demo --db (Join-Path $tmp "mve07.db")
.\.venv\Scripts\python.exe -m seednode.mve09 demo --db (Join-Path $tmp "mve09.db")
.\.venv\Scripts\python.exe -m seednode.mve10 demo --db (Join-Path $tmp "mve10.db")
.\.venv\Scripts\python.exe -m seednode.mve10 demo --db (Join-Path $tmp "mve10-fault.db") --fault-round
```

See [EXPERIMENTS.md](EXPERIMENTS.md) for the full A/B/C reproduction classification: what needs no key, what needs a real model, and what cannot be reproduced from the public source alone.

## Known Limitations

The short list; see [LIMITATIONS.md](LIMITATIONS.md) for the complete status.

- **G1 is not accepted.** There is no complete G1 evidence/demonstration; E1 is not demonstrated, E2/E3/E4 are partial.
- **MVE-02 and MVE-03 are not integrated into `g1_node`.** They are standalone experiments with fresh-DB preconditions.
- **No real external action, tool, or permission Grant system.** Current "actions" are controlled local comparisons, capability calls, and model choice parsing.
- **Real semantic evidence is one default-prompt request.** Not a general semantic benchmark or multi-prompt evaluation.
- **Reliability limits.** G-01 covers single-process application-exception rollback only. F-1’s original outbox-read flake root cause was not proven. Concurrency, process kill, OS crash, power loss, long-duration soak, and multi-client stress are not covered.
- **Windows-only runtime.** Linux/macOS compatibility is not claimed.
- **Source-only packaging.** No build backend or PyPI distribution; `pip install` is not supported.
- **Task C is paused/not run.** The Windows acceptance host is not part of this release candidate.

## Contributing

External contributions are welcome for well-scoped fixes, documentation improvements, tests, and new experiment proposals that remain within the research scope. Start with [CONTRIBUTING.md](CONTRIBUTING.md). Do not submit credentials, real databases, personal data, or internal audit material.

In short:

- open an issue describing the problem/experiment before large changes;
- keep changes small and add tests;
- run the full Windows/Python 3.12 test suite;
- never weaken or delete tests to make a build pass;
- report security issues privately as described in [SECURITY.md](SECURITY.md).

## Security

Please do not post unpatched vulnerability details or secrets in a public issue. Use GitHub Security Advisories on the repository (private vulnerability reporting) or contact the maintainer privately through the repository. See [SECURITY.md](SECURITY.md) for credential handling, sensitive data rules, supported versions, and known boundaries.

This project is a research prototype and has not undergone a production security audit.

## License

Licensed under the **Apache License, Version 2.0**. See [LICENSE](LICENSE).

Copyright 2026 Liulei.

Third-party Python packages are not bundled. The standard library and platform APIs are used under their own terms; this project does not relicense them. CI workflow actions are external GitHub actions and are not vendored.

## Documentation

- [ARCHITECTURE.md](ARCHITECTURE.md) — current code mapping, layers, lifecycle, models, data flow, integration boundaries.
- [EXPERIMENTS.md](EXPERIMENTS.md) — MVE-01..10, G-01, I1, I2, reproduction commands, evidence classes.
- [LIMITATIONS.md](LIMITATIONS.md) — verified / partial / not implemented / not demonstrated / not accepted status.
- [CONTRIBUTING.md](CONTRIBUTING.md) — development and contribution workflow.
- [SECURITY.md](SECURITY.md) — vulnerability reporting and data/credential rules.
- [CHANGELOG.md](CHANGELOG.md) — release candidate notes.

---

**Release candidate note:** `0.1.0-public-rc1` is prepared for Human Owner release review. It is not an accepted G1 version and must not be described as production-ready or fully autonomous.
