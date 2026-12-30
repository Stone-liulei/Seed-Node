# Limitations and Current Status

This document states what Seed Node G1 at release candidate `0.1.0-public-rc1` has demonstrated, what is partial, what is not implemented, what is not demonstrated, and what is not accepted. It is intentionally conservative: an experiment passing does not imply a production capability or G1 acceptance.

## Status Vocabulary

- **Verified (experimental):** supported by deterministic tests and/or a documented reproducible experiment within a stated scope.
- **Partially Verified (Partial):** some experimental evidence exists, but the full behaviour, controls, or integration are incomplete.
- **Not Implemented:** the code or workflow does not exist or is not wired into the current integrated node.
- **Not Demonstrated:** not enough evidence has been collected to support the claim.
- **Not Accepted:** G1 as a whole has not passed the required acceptance gates and no Human Owner acceptance has been given.

## Overall Status

| Area | Status | Notes |
|---|---|---|
| G1 | **Not Accepted** | No complete G1 evidence/demonstration; 14 original criteria have no formal PASS; E1–E4 are not fully demonstrated; G1 acceptance is not implied by MVE tests |
| E1 — feedback produces active perception | **Not Demonstrated** | MVE-02/03 are controlled standalone experiments; no complete E1 main/control arms with real input, model, environment response, and hidden variants |
| E2 — capability acquisition/composition | **Partial** | MVE-07 local explicit acquire/self-test/compose; provider replacement; no automatic discovery, real tools, or grant system |
| E3 — mechanism replacement/continuity | **Partial** | Provider-slot replacement with validation/failure/rollback/restart in experiments; no formal mechanism/ChangeProposal workflow |
| E4 — multi-round change | **Partial** | Deterministic MVE-10/I1/I2 multi-round loops; no full E4, real environment changes, or long-duration studies |
| 14 original criteria | **No formal PASS** | Some criteria have partial or experimental evidence, but none has been formally accepted as a complete G1 acceptance result |
| Eight abilities | **2 Supported (experimental), 6 Partial** | Memory and Learning have experimental support; Perception, Understanding, Reasoning, Action, Feedback, Self-Model are Partial |
| R1–R10 / L3 | **Partial / Not fully demonstrated** | R5 (long model/tool wait heartbeat) and R9 (keeps running after harness exit) were not formally demonstrated; no OS crash/power-loss/concurrency matrix |
| Task C / Windows acceptance host | **Not Accepted (Paused)** | Task C was not run for this candidate; 46 case IDs exist in the internal host, 20 labeled NOT_IMPLEMENTED; it is excluded from this release candidate |
| Production readiness | **No** | Research prototype only; no production support, security certification, or SLA |

## 1. G1 Is Not Accepted

**G1 NOT ACCEPTED.** The release candidate is a research prototype built from MVE-01..10, G-01, I1, and I2. It does not implement or demonstrate the full original G1 design. No G1 acceptance gate has been signed by the Human Owner.

## 2. E1 Is Not Demonstrated

E1 (feedback → active perception → new information → updated behaviour) is the core go/no-go experiment and is **Not Demonstrated** as a complete experiment. Related pieces exist:

- MVE-02: controlled retry → persistent Need → follow-up choice (standalone).
- MVE-03: controlled information gap → local query → Observation → choice (standalone).
- MVE-05/06: model-backed semantic multiple choice in a controlled prompt.
- MVE-04/I2: policy learning.

These pieces do not form one E1 scenario with real raw feedback, hidden variants, multiple arms (no gap / different gap / unavailable), and full origin chains. No claim of general semantic understanding or autonomous information seeking is made.

## 3. E2, E3, E4 Are Partial

- **E2 Partial:** MVE-07 uses explicit acquisition of two local pure-function capabilities; `g1_node` installs providers from MVE-08, not via MVE-07's explicit acquire path. There is no automatic discovery/approval, no real tool or knowledge capability, no external side effects, and no grant rejection.
- **E3 Partial:** provider replacement is an experimental slot model (`mve.provider` Memory + `mve08.slots`). MVE-08 demonstrates 14→15→14 and failed-replacement protection; MVE-09/MVE-10 add learning-driven replacement and rollback. There is no formal mechanism table/ChangeProposal workflow, no isolated old/new verification before commit, and no crash-atomic replacement evidence.
- **E4 Partial:** MVE-10/I1/I2 show five-round deterministic feedback learning, provider changes in both directions, restart continuity, and one policy loop. There is no real environment change, no long-duration window, no complete set of reset/static/feedback-withdrawal controls, and no concurrency/OS-crash evidence.

## 4. MVE-02 and MVE-03 Are Not Integrated into `g1_node`

`g1_node` reuses selected helpers from MVE-01, MVE-05, MVE-06, MVE-07 (`_is_int` only), MVE-08, and MVE-09, and integrates MVE-04 policy functionality. It does **not** import `mve02`, `mve03`, or `mve10`.

- MVE-02 Need formation and MVE-03 query/Observation remain standalone fresh-DB experiments.
- `g1_node` has no Need/Observation task family and produces no `mve.need.*`/`mve.observation.*` events in its compute/policy/semantic flows.
- MVE-10 is a standalone choreography; `g1_node` reproduces multi-round compute learning by repeated MVE-09 tasks.
- MVE-07's explicit acquire/validate/capability-memory path is not used by `g1_node`; only the integer helper is reused.

## 5. Eight Abilities: Only Memory and Learning Are Supported at Experimental Level

| Ability | Status | What exists / what is missing |
|---|---|---|
| Perception | Partial | Passive inputs and controlled queries; no real active perception or external sensing |
| Understanding | Partial | Real model multiple-choice on one default prompt; controlled option parsing; not a general semantic evaluation |
| Memory | **Supported (experimental)** | Feedback/Need/Observation/Policy/Provider/Self-model memories; restart continuity; no long-term memory governance |
| Reasoning | Partial | Controlled comparisons, candidate search and expected/actual matching; no full premise-changing counterfactual reasoning suite |
| Action | Partial | Controlled local comparisons, provider calls, model choice; no real external action/tool side effects or grants |
| Feedback | Partial | `satisfied`/`retry` and expected/actual comparison; no unified partial/violated/error/unknown taxonomy |
| Learning | **Supported (experimental)** | MVE-04/09/10 policy/provider learning, controls, restart; deterministic local candidate search only |
| Self-Model | Partial | MVE-09/I2 self-model revisions with capabilities and descriptive permissions; `permissions` are not enforced as an authorization gate and do not drive decisions by themselves |

## 6. No Real Action, Tools, or Grant System

The codebase has no real external tool execution, no external environment side effects, no default-deny permission decision, no grant/approval workflow, and no prompt-injection isolation for real tools. “Action” in MVE experiments is a controlled local comparison/capability call/model choice. MVE-07 capabilities are pure local functions (`add`, `double`). Do not treat `Action`, `Capability`, or `Grant` as production features.

## 7. Task C Is Not Run and Is Not Part of This Candidate

The Windows acceptance host under `acceptance/windows/` was **excluded** from the public release candidate. It was paused and did not receive a successful platform acceptance. In the audited internal snapshot it had 46 case IDs, 20 of them labeled `NOT_IMPLEMENTED`, and no platform acceptance execution record for this candidate. It must not be cited as Windows platform acceptance. If the project later decides to include it, it must first pass a formal review of the static risk findings (including process-handle, cleanup, runner exit-code, and run-directory reuse concerns) and receive sanitisation for host/user data.

## 8. Reliability Boundaries

- **G-01** proves only single-process application-layer exception rollback for the learning application transaction. It does **not** prove OS crash, power-loss, process kill during a transaction, SQLite commit-unknown, concurrent-writer, or fsync semantics.
- **F-1** (outbox transient-read failure) was handled by retrying only the read of the same outbox within the timeout. The underlying cause of the transient read failure was **not established**. Windows file visibility delays or antivirus scanning are possible explanations, not verified causes. There may be other I/O, permission, or concurrency failures outside this fix.
- **F-2** is an observed audit-retention limitation: after a policy reset, `last_policy_reset` is visible in state/status until the next policy trial rewrites the MVE-04 context; the reset Event remains.
- Tests cover normal stop, single-instance lock, bounded heartbeat/status, and specific failpoints. They do not establish long-running operation, recovery from kill/power loss, concurrent clients, multiple nodes sharing a home, database corruption, disk-full, or latency/performance guarantees.
- `RuntimeFileLock` and `RuntimeInstance` are Windows-oriented foundation mechanisms; no production fencing/distributed consensus is present.
- Heartbeat during long model/tool waits (R5) and operation after the controlling harness exits (R9) were not formally demonstrated.

## 9. Real Model Evidence Is Limited

- Real model calls are optional and outside the deterministic test suite.
- The integrated I2 semantic path has one observed default multiple-choice model call (`alpha,beta,gamma`, target `beta`), producing `beta`/satisfied, with usage of 71 prompt + 5 completion tokens and latency of 735.451 ms. The request default was `deepseek-chat`; the response model label was `deepseek-flash`.
- MVE-05 and MVE-06 also have one historical real model call each. The historical application ledger accounts for seven calls in total, but only three calls have archived primary call records. The remaining ledger entries are not independently verified against provider billing records.
- No multi-prompt evaluation, Chinese prompt evaluation, failure/timeout/invalid-JSON path through the integrated node, model comparison, statistical significance, or safety evaluation of model outputs is claimed.
- Real model results are not deterministic and are not guaranteed to reproduce. API keys are never required for the deterministic test suite.

## 10. Packaging and Platform Limitations

- This candidate is **source-only**. There is no build backend/setuptools configuration; `pip install .` is not a supported or verified path and fails offline in a clean venv without setuptools. Use the checkout and `python -m unittest` / `python -m seednode.g1_node`.
- Windows 10/11 + Python 3.12 is the only validated platform. Linux/macOS compatibility is not claimed; runtime locking and process handling rely on Windows-specific behaviour.
- The node is a foreground process; there is no Windows service, systemd unit, daemon installer, HTTP API, or production supervision.
- No CI pipeline evidence is claimed from GitHub Actions; the CI workflow added to the repository is a configuration for future runs and was statically checked locally, not executed remotely in this remediation.
- `acceptance/windows/` is not shipped. The repository includes only the source/tests/docs needed for the research candidate.

## 11. MVE Passing Does Not Equal Production Capability

Each MVE passes a narrow experimental criterion. None of them is a production guarantee. In particular:

- MVE-01..04 use controlled options/local oracles, not real environments.
- MVE-05/06 demonstrate a model can participate in a controlled choice loop; they do not demonstrate general correctness or safety.
- MVE-07..09 use local pure-function providers and a deterministic candidate search; they are not a general capability platform, skill library, or model training.
- MVE-10/I1/I2 are bounded deterministic or single-observation experiments; they are not G1/E4 acceptance or production reliability.

## 12. Known Gaps and Deferred Work

The following remain open (not release blockers for a clearly labelled experimental research candidate, but they are real limitations):

- Integrate MVE-02/03 Need/Observation/active-query into `g1_node` and a unified loop.
- Build a real E1 experiment with hidden inputs, real model understanding, raw environment feedback, counterfactual arms, and independent evaluation.
- Add a real external action/tool boundary and a default-deny grant mechanism.
- Add concurrency, crash/power-loss, long soak, multi-client, and recovery tests; complete R1–R10/L3.
- Expand real semantic evidence beyond one default prompt; evaluate model variability/failures.
- Add a package build/install path if PyPI distribution is desired; keep source-only if not.
- Decide whether the Windows acceptance host/Task C belongs in scope; if so, review and fix its known static risks before running it.
- Normalize O-3-style cross-record learning attribution so `mve.learning.applied` can carry full target ids; current linkage requires `last_learning`, `mve.provider.replaced`, and the new provider memory.
- Clean up historical internal documentation/hashes; public docs do not reuse stale internal hashes.
- No formal G1 acceptance, Verification Engineer sign-off, or Human Owner release acceptance is included in this candidate.

## 13. Public Release Status of This Candidate

This release candidate has completed the documented remediation of the pre-release audit blockers (personal paths, license, documentation, source-only run path, Git baseline, and CI configuration). It is ready for **Human Owner release review**, not automatic publication approval. The repository may be staged on GitHub as a private repository. No public visibility change or formal GitHub Release has been authorized. It is not a formal G1 acceptance. Public release requires separate Human Owner authorization.
