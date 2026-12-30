# Experiments

This document is the public experiment record and reproduction guide for Seed Node G1, release candidate `0.1.0-public-rc1`. It covers **MVE-01 through MVE-10, G-01, I1, and I2**, and repeats the experiment-specific points required to reproduce them.

These are **experiments**, not G1 acceptance. Results below are historical experimental observations and deterministic test expectations; G1 remains **not accepted** (see [LIMITATIONS.md](LIMITATIONS.md)).

## 1. Experimental Environment

| Item | Value |
|---|---|
| OS | Windows 10/11 (x64); runtime uses Windows file-lock/`msvcrt` semantics; Linux/macOS not validated for this release candidate |
| Python | CPython 3.12.x (validated with 3.12.14) |
| Dependencies | none; Python standard library only |
| Database | temporary SQLite DBs under `%TEMP%` (or another outside-repo path), schema version 2 |
| Node home | explicit external `--home` for `g1_node`/`mve06`; never `var/` |
| Model | DeepSeek via `seednode.mve05.DeepSeekModelAdapter`; only semantic experiments use it; no key is required for deterministic tests |
| Test harness | `python -m unittest`; deterministic tests use fakes/mocks/temporary homes; no real network |
| Source baseline | public source checkout, no pip install required (source-only delivery) |

All demonstrations must use fresh temporary databases and external node homes. Do not point any experiment at an existing project database, a real node home, or the repository's `var/` directory.

Run all commands from the repository root with a Python 3.12 environment, for example:

```powershell
py -3.12 -m venv .venv
.\.venv\Scripts\python.exe -m unittest discover -s tests -v
```

The audited pre-remediation baseline had 421 deterministic tests passing. This release candidate adds 4 release-path tests for B-01 and validates **425 tests** (all green, Windows + Python 3.12). The suite is deterministic; this release candidate's validation did not make any real model call.

## 2. Test Baseline

| Suite / area | Audited baseline | Current RC | Notes |
|---|---:|---:|---|
| Full `unittest discover -s tests` | 421 tests pass | **425 tests pass** | 4 added tests are in `tests/test_release_paths.py`; no original test removed or weakened |
| Original foundation tests | 340 | 340 | includes `test_storage`, `test_runtime`, `test_node_runtime`, `test_cognition*`, `test_local_minimal_processor` |
| MVE tests | 72 (MVE-01..10) | 72 | `test_mve01.py` … `test_mve10.py` |
| `g1_node` tests | 9 | 9 | `test_g1_node.py` |
| Release-path tests | 0 | 4 | home-derived defaults, key env override, public path scan |

The current suite count is printed by unittest; the count above was verified in the clean-copy validation described in the release remediation report (not carried over from the pre-remediation audit). Tests do not call real models; model-protocol tests use local loopback mocks or fake adapters.

## 3. MVE-01 — Feedback Changes the Next Choice

- **Objective:** show that a persisted feedback memory, not a global variable or a fixed round number, changes a later choice for the same task.
- **Preconditions:** fresh temporary DB; options `alpha,beta`; controlled environment target (`beta` default); no model/key/network.
- **Execution entry:** `python -m seednode.mve01 demo --db <fresh-temp-db> [--target beta|alpha]`.
- **Reproduction steps:** run the demo with a fresh path and `--target beta`; optionally run the control with `--target alpha`.
- **Observed results:** with target `beta`, the first round chooses `alpha` (`retry`, hint `beta`); a second round after reopening the DB chooses `beta` (`satisfied`). With target `alpha`, the choice remains `alpha`. Tests also run the two cycles in separate OS processes and mutate only the feedback Memory hint, causing the later choice to follow the Memory content.
- **Test evidence:** `tests/test_mve01.py`; subprocess, guard, DB/event/memory checks.
- **Limitations:** controlled two-option comparison only; not E1; no real environment, model, tool, or production memory retrieval.

## 4. MVE-02 — Persistent Need Drives a Follow-Up

- **Objective:** show that failed feedback can create a persistent need that changes the next action without a new external input.
- **Preconditions:** fresh temporary DB; controlled options/target; MVE-01 helpers; no model/network.
- **Execution entry:** `python -m seednode.mve02 demo --db <fresh-temp-db> [--target beta|alpha]`.
- **Reproduction steps:** run on a fresh DB. MVE-02 performs an initial task and a Need-driven follow-up; use `--target alpha` for an alternative target/control.
- **Observed results:** a retry on the first task creates an active `mve.need` Memory, `mve.need.created` Event, and `mve02.open_need` state. A later follow-up reads the Need hint and chooses the hinted option; a matching outcome closes/satisfies the Need. If the first task already succeeds, no Need is created. Mutating the Need Memory hint changes the follow-up choice.
- **Test evidence:** `tests/test_mve02.py`; Need Memory/Event/state checks, hint mutation, guard, recovery.
- **Limitations:** **standalone fresh-DB experiment; not integrated into `g1_node`.** Need is a Memory+Event+state expression, not a formal Need table/state machine; no concurrency/crash atomicity; not E1.

## 5. MVE-03 — Information Gap → Query → Observation → Choice

- **Objective:** when a task lacks the information needed to choose, perform a controlled read-only query action, persist the raw Observation, and use it to change a later choice.
- **Preconditions:** fresh temporary DB; controlled local read-only oracle; options `alpha,beta`; no real tools/model.
- **Execution entry:** `python -m seednode.mve03 demo --db <fresh-temp-db> [--target beta|alpha] [--task-target alpha|beta] [--query-unavailable]`.
- **Reproduction steps:** run with default target `beta`; run the known-target control with `--task-target`; run the unavailable-query control with `--query-unavailable`.
- **Observed results:** when the task does not contain the target, the node creates an information Need and a query Action; the returned value is persisted as an `mve.observation` Event/Memory; a later choice uses that Observation. With a supplied target, no query is issued. When the query is unavailable, the result is not fabricated and no false success is produced.
- **Test evidence:** `tests/test_mve03.py`; four-arm behaviour, Observation/Decision/Feedback checks, guard, recovery.
- **Limitations:** **standalone fresh-DB experiment; not integrated into `g1_node`.** Query is a controlled local oracle, not real active perception or an external tool; not E1.

## 6. MVE-04 — Policy Memory Learning, Persistence, and Reset

- **Objective:** feedback updates a persistent policy; later tasks change choice; restart keeps the policy; reset restores default behaviour.
- **Preconditions:** temporary DB (fresh for the canonical demo); options; environment target; no model/network.
- **Execution entry:** `python -m seednode.mve04 demo --db <fresh-temp-db> [--target beta|alpha] [--reset-after-first]`.
- **Reproduction steps:** run the demo; to exercise reset between trials, add `--reset-after-first`. In `g1_node`, use the policy commands in §15.
- **Observed results:** with target `beta`, trial 1 defaults to `alpha` (`retry`) and learns a policy preferring `beta`; trial 2 (new input, no target/hint supplied) chooses `beta` via policy memory. With reset between trials, the second trial returns to default-first and fails. Changing the policy Memory content changes the choice. Policy learning is not triggered without retry feedback.
- **Test evidence:** `tests/test_mve04.py`; `test_g1_node.py` (policy integration, restart, reset, `--no-learn-policy`).
- **Limitations:** controlled option choice; not real environment or production policy engine. Known observation: after reset, the `last_policy_reset` field is present until the next `mve04.run_trial` rewrites its context; the reset Event remains. No concurrent writer tests.

## 7. MVE-05 — Open Semantic Input and Real DeepSeek Path

- **Objective:** compare a structural baseline (always first option) with a real model adapter on an open natural-language multiple-choice prompt.
- **Preconditions:** fresh temporary DB; for the model arm, a DeepSeek key (default `Path.home()/.seed-node/model.key`, override `SEED_MODEL_KEY_FILE`), network access, and explicit approval for provider use/cost. No key is needed for the baseline arm or unit tests. Historical real-model calls are historical observations only; unit tests use mocks/fakes, and the default reproduction does not call a real model.
- **Execution entry:**
  - baseline: `python -m seednode.mve05 demo --db <fresh-temp-db> --mode baseline`
  - model: `python -m seednode.mve05 demo --db <fresh-temp-db> --mode model` (one real call)
- **Reproduction steps:** the baseline arm is deterministic and offline. The model arm sends one synthetic multiple-choice prompt and parses a strict JSON `{"choice": ...}` response. A key is read only at call time; it is never written to DB/events/stdout by the code.
- **Observed results (historical, audited):** baseline selects `alpha` and records a mismatch when target is `beta`; one real DeepSeek call returned `beta`, `matched=true`, `satisfied`, with a recorded usage of 71 prompt + 5 completion tokens and model label `deepseek-flash` (the request default is `deepseek-chat`; the API response label was recorded as `deepseek-flash`). The event chain and DB were consistent; no key material was stored.
- **Test evidence:** `tests/test_mve05.py` (mock/absent-key; strict parser, baseline/model arms protocol, event/key isolation); audited real-call evidence is historical and not part of the public repository.
- **Limitations:** one default prompt historically; not a semantic benchmark or general understanding evidence; requires network/key/budget; model/provider mapping and latency vary. Real-model reproduction is **class B** below.

## 8. MVE-06 — Minimal Independent Semantic Node

- **Objective:** a foreground independent OS process with a home directory, lock, file queue, heartbeat/status/stop, and a real semantic multiple-choice request.
- **Preconditions:** explicit external `--home`; for `ask`, a model key/network/approval. Tests use mock HTTP + dummy key + temporary home; no real network. The historical real call is a historical observation only; the default reproduction and tests use mocks/fakes and do not call a real model.
- **Execution entry:**
  - `python -m seednode.mve06 start --home <external-home>`
  - `python -m seednode.mve06 ask --home <external-home> [--prompt ... --options ... --target beta]`
  - `python -m seednode.mve06 status --home <external-home>`
  - `python -m seednode.mve06 stop --home <external-home>`
- **Reproduction steps:** start in one terminal; ask from another; inspect status; stop. Use a fresh external home. The node persists the same process identity/state across restarts with a new run id.
- **Observed results:** an independent node process handled a real semantic request (`beta`, satisfied) and persisted state; a second start while running was rejected; restart reused stored state; the request used one model call. Tests verify task1→task2 state continuity, lock rejection, invalid-task behaviour, and no DB creation when asking without a running node.
- **Test evidence:** `tests/test_mve06.py` (4 tests; local mock, temporary home, no real call).
- **Limitations:** foreground only; single-writer; no HTTP API/service; real `ask` consumes model budget; **not the current integrated entry**; `g1_node` reuses helper functions but does not call `mve06.start_node/main`. MVE-06 is not integrated with MVE-02/03/04/07–10 policy/learning state.

## 9. MVE-07 — Capability Acquisition, Self-Test, and Composition

- **Objective:** acquire explicitly described local capabilities, validate them with self-tests, and compose `add` then `double`.
- **Preconditions:** fresh temporary DB; local pure-function catalog; no model/network.
- **Execution entry:** `python -m seednode.mve07 demo --db <fresh-temp-db>`.
- **Reproduction steps:** run the demo; also covered by tests with `a=5,b=6` and expected-target mismatch.
- **Observed results:** without acquisition, the task reports missing capabilities `["add","double"]` and produces no value. Acquiring `add` passes `(2,3)→5` self-test; acquiring `double` passes `4→8`. With both active, `add(3,4)=7` then `double(7)=14`. For `a=5,b=6`, the result is `11→22` (not hard-coded 14). With expected `15`, value is 14, `matched=false`, verdict `retry`; superseding a capability Memory makes it missing again.
- **Test evidence:** `tests/test_mve07.py` (9 tests); self-test, missing, idempotency, unknown capability, composition, guard, CLI.
- **Limitations:** explicit acquisition, not automatic discovery; only two local pure functions; fixed composition plan; no Grant/real tools; `g1_node` uses only `_is_int` from MVE-07 (explicit acquire/validate is not integrated).

## 10. MVE-08 — Provider Replacement, Failure, and Rollback

- **Objective:** replace a participating `transform` provider, observe a behavioural change, reject failed replacements, and restore the old provider.
- **Preconditions:** fresh temporary DB; add + transform v1 installed; no model/network.
- **Execution entry:** `python -m seednode.mve08 demo --db <fresh-temp-db>`.
- **Reproduction steps:** run the demo: install `add` + `double_v1`, task `14`, replace with `double_inc_v2`, task `15`, replace back with `double_v1`, task `14`. Tests inject unknown/self-test-failing providers.
- **Observed results:** `values=[14,15,14]`, all matched/satisfied, same process, inputs=3, state version 7. Failed replacement (unknown provider or failing self-test) left the active provider, state, events, and memories unchanged; the next task still used the previous provider. Old provider memory was superseded; new/active provenance and rollbacks were recorded.
- **Test evidence:** `tests/test_mve08.py` (8 tests), including failed replacement snapshots, guard, CLI and recovery.
- **Limitations:** provider slot is an experimental `mve.provider` Memory + state pointer, **not** a formal mechanism table/ChangeProposal workflow. No concurrent writers, crash injection, real external side effects, or service-level replacement.

## 11. MVE-09 — Feedback-Driven Learning and Self-Model

- **Objective:** a failed feedback/retry can make the node search validated alternative providers, replace the transform provider when an alternative matches the expected target, and update a self-model.
- **Preconditions:** fresh temporary DB; MVE-08 providers; deterministic candidate search; no model/network. G-01 fix included.
- **Execution entry:** `python -m seednode.mve09 demo --db <fresh-temp-db>`.
- **Reproduction steps:** run the demo: task 1 expected 14 (satisfied, no learning); task 2 expected 15 using v1 (retry → learn v2, self-model rev 2); task 3 expected 15 (v2, satisfied).
- **Observed results:** `values=[14,14,15]`, verdicts `[satisfied,retry,satisfied]`, self-model revisions `[1,2]`, state version 8. A no-match target writes `mve.learning.no_change` and changes nothing; success feedback does not learn; `learn=False` disables learning; `a=5,b=6,expected=23` leads to v2=23; restart preserves the learned provider and self-model.
- **Test evidence:** `tests/test_mve09.py` (11 tests, including G-01 failpoint test); `test_g1_node.py` exercises the integrated compute path.
- **Limitations:** deterministic local candidate search over a fixed catalog, not model training or autonomous code change. Approval/grants and candidate filtering beyond expected-result matching are not implemented. O-3-style audit linkage: `mve.learning.applied` does not itself carry the new memory id; `last_learning`, `mve.provider.replaced`, and the new provider memory provide it.

## 12. MVE-10 — Multi-Round Feedback Loop

- **Objective:** show several rounds of feedback learning in one process, with provider changes in both directions, a fault round, and restart continuity.
- **Preconditions:** fresh temporary DB; MVE-09/08; no model/network.
- **Execution entry:**
  - `python -m seednode.mve10 demo --db <fresh-temp-db>`
  - `python -m seednode.mve10 demo --db <fresh-temp-db> --fault-round`
- **Reproduction steps:** run normal and fault-round demos with separate fresh DBs. The normal sequence is (3,4,14), (3,4,15), (5,6,23), (5,6,22), (5,6,22).
- **Observed results:** normal `values=[14,14,23,23,22]`, `verdicts=[satisfied,retry,satisfied,retry,satisfied]`, `learned=[false,true,false,true,false]`, revisions `[1,2,3]`, transitions v1→v2→v1, state version 12. The fault-round demo injects a learning failure after provider replacement before round 2; the DB hash and logical snapshot are identical before/after the failed step, then it learns v2 and continues to the same main results (state version 13, inputs 6). A new Python process on a copy of the DB continues with 22/satisfied and no new learning.
- **Test evidence:** `tests/test_mve10.py` (5 tests); `tests/test_mve09.py` for G-01; `test_g1_node.py` for integrated five-round flow.
- **Limitations:** `mve10` is a standalone choreography module and is **not imported by `g1_node`**; `g1_node` produces multi-round behaviour by repeated MVE-09 calls. Fault injection covers an application-level failpoint, not OS crash/power loss; fixed five rounds and limited parameter combinations; no concurrency or long-duration soak.

## 13. G-01 — Transaction Atomicity of Learning Application

- **Objective:** make one learning application atomic: learning event, provider replacement, self-model update, and state updates either all commit or all roll back.
- **Preconditions:** MVE-09 database state after a retry task, before learning; failpoint injection is a private test hook.
- **Execution entry:** exercised by `tests/test_mve09.py` (G-01 test) and `tests/test_g1_node.py`; no public standalone CLI.
- **Reproduction steps:** run the MVE-09 test suite; the test prepares a retry, calls `learn_from_feedback` with failpoints `after_learning_applied`, `after_provider_replaced`, `after_self_model`, checks a full snapshot/DB hash against baseline, then performs a normal learning retry.
- **Observed results:** each injected failure raises `MVE09Error` and leaves the whole DB snapshot identical to baseline (no learning event, no replacement, no self-model change, no state change). After failures, a normal learning call succeeds (v2, rev2), and a subsequent task reaches 15/satisfied.
- **Test evidence:** `tests/test_mve09.py` (11 tests incl. G-01); earlier independent fault probe recorded 32/32 and 3 failpoints in the historical evidence (not shipped).
- **Limitations:** single-process, application-exception rollback only. Not OS crash, process kill, power loss, concurrent writers, or SQLite commit-unknown. It does not cover the whole application, only the learning-application transaction.

## 14. I1 — Integrated Node Lifecycle and Compute Learning

- **Objective:** run the older node shell, MVE-08 provider installation, and MVE-09 learning as one independent OS node process with one queue/DB/process; verify restart and history continuity.
- **Preconditions:** explicit external `--home`; no model/key for compute tasks.
- **Execution entry:** `python -m seednode.g1_node start --home <home>`; from another terminal `ask --home <home> --a 3 --b 4 --expected 14` etc.; `status`; `stop`.
- **Reproduction steps:** start node, send the five asks from README; stop; restart same home; send sixth ask `(5,6,22)`; stop.
- **Observed results (historical evidence):** five asks `values=[14,14,23,23,22]`, learned `[false,true,false,true,false]`, self-model revisions distinct 1,2,3; process identity same across restart, new run id; sixth ask 22/satisfied with no new learning; model events 0 for compute. (The exact state version can depend on whether other task families are mixed in the same home; the state and event counts above were recorded for a compute-only home.)
- **Test evidence:** `tests/test_g1_node.py` (I1/I2 integrated tests; real subprocesses, temp homes, no model).
- **Limitations:** I1 integrated only compute learning; it did not include policy or real semantic model; MVE-02/03 not integrated; no concurrent clients; Windows only.

## 15. I2 — Policy Integration, Real Semantic Verification, and F-1

- **Objective:** add MVE-04 policy tasks to `g1_node`; validate one real semantic default prompt through the integrated node; harden an outbox-read transient failure.
- **Preconditions:** external `--home`; no key for policy/compute; one approved real semantic call requires key/network/budget. The I2 real semantic observation is historical; unit tests use a fake adapter, and no real model call is required for the deterministic I2/policy/compute reproduction.
- **Execution entry:**
  - policy: `ask --home <home> --options "alpha,beta" --target beta` (no `--prompt`); `--no-learn-policy`; `--reset-policy`.
  - semantic: `ask --home <home> --prompt "<question>" --options "alpha,beta,gamma" --target beta`.
  - compute: `ask --home <home> --a 3 --b 4 --expected 15`.
- **Reproduction steps (deterministic policy):** start fresh node, send `compute 14`, policy trial 1 (`alpha`/retry → learned beta), policy trial 2 (`beta`/satisfied), stop, restart, policy trial 3 (`beta`/satisfied), `--reset-policy`, policy trial 4 with `--no-learn-policy` (`alpha`/retry), compute expected 15 twice (learn v2 then satisfied).
- **Observed results (historical):** policy behaved as above; old/new policy memory and `mve.policy.updated/reset` events were recorded; compute learning still worked alongside policy; model events were zero for policy/compute. One real semantic request through `g1_node` used the default prompt (`alpha,beta,gamma`, target `beta`), returned `beta`/satisfied/model_adapter, usage 71 prompt + 5 completion tokens, latency 735.451 ms; it produced `mve.model.requested/responded` and did not create compute learning or provider changes. A transient unreadable outbox (F-1) caused an early `ask` exit while the task had succeeded; the client now retries reading the same outbox within the timeout without resending the inbox. The original root cause of the transient failure was not proven.
- **Test evidence:** `tests/test_g1_node.py` (9 tests: I1 compute, policy/restart/reset/compute coexistence, request classification errors, guard, fake-adapter semantic, missing provider, CLI mapping, F-1 transient/permanent read retry); `tests/test_mve04.py`; `tests/test_release_paths.py`.
- **Limitations:** real semantic evidence is one default prompt only; no Chinese prompt/failure/timeout/path test in this release; F-1 fix is limited to `MVE06Error` from outbox reading; root cause unproven; policy is a controlled option experiment; no MVE-02/03; concurrency/crash not tested.

## 16. Feedback Experiments

MVE-01, MVE-02, MVE-04, MVE-08, MVE-09, MVE-10, and I1/I2 all contain feedback loops of different scopes: hint → choice; retry → Need; retry → policy; feedback → candidate learning → provider replacement → self-model; retry → multi-round provider changes. Tests compare satisfied vs retry, no-feedback/`learn=False` controls, reset, and no-match cases. Feedback categories beyond `satisfied`/`retry` are not implemented as one unified production taxonomy.

## 17. Memory Persistence Experiments

Memory persistence is exercised by reopening the database in new Python processes and/or restarting `g1_node`/`mve06` homes: MVE-01 feedback hint, MVE-02 Need, MVE-03 Observation, MVE-04 policy, MVE-08 provider memories, MVE-09 self-model, I1/I2 node state. `mve.provider`/`mve.self_model` Memories are superseded rather than deleted; `recover()` scans cognition chains and reports conflicts. Memory content can be checked from SQLite; G-01 prevents half-applied learning state under the tested application failpoints.

## 18. Policy Persistence Experiments

MVE-04 and `g1_node` I2: trial 1 retry learns `beta`; trial 2 selects `beta` via policy memory; process/home restart preserves policy; reset clears the active policy; the next trial without policy defaults to first option; `--no-learn-policy` records a retry without changing policy. F-2 observation: after reset, `last_policy_reset` is preserved only until the next trial context is written; the reset Event remains.

## 19. Mechanism Replacement Experiments

MVE-08 and MVE-09/MVE-10: provider slot `transform` is replaced v1→v2 and back, with validation, old/new memory ids, provider event payloads, active-state pointers, failed replacement zero-write, and restart continuity. This is **provider-slot replacement**, not a formal mechanism-change workflow. See [ARCHITECTURE.md](ARCHITECTURE.md) §7/§13.

## 20. Learning Experiments

MVE-09: retry feedback on an expected target causes candidate providers to be actually invoked on the intermediate value; only an exact expected-target match is accepted; learning writes a learning event, provider replacement, self-model update, and state updates in one transaction. Success/no-match/`learn=False` controls do not learn. MVE-10 repeats this across five rounds with both directions (v1→v2→v1). I1/I2 expose the same path through `g1_node`.

## 21. Transaction Atomicity Experiments

G-01 and MVE-10 fault-round; see §13. Three MVE-09 failpoints (after learning event, after provider replacement, after self-model) produce full rollback; normal retry then succeeds. `test_g1_node.py` covers F-1 read retry (not a transaction) and policy/compute integration. No crash/power-loss/concurrency tests.

## 22. Deterministic Reproduction — Class A (no key, no network)

These can be reproduced from the public checkout on Windows + Python 3.12, using temp DBs/homes:

All demonstrations must use fresh temporary databases and external node homes. Do not point any experiment at an existing project database, a real node home, or the repository's `var/` directory.

```powershell
# from repo root after creating .venv
.\.venv\Scripts\python.exe -m unittest discover -s tests -v

# deterministic demos (use a fresh path per run)
$tmp = Join-Path $env:TEMP ("seed-node-demo-" + [guid]::NewGuid().ToString("N"))
New-Item -ItemType Directory -Path $tmp | Out-Null
foreach ($m in "mve01","mve02","mve03","mve04","mve07","mve08","mve09","mve10") {
  .\.venv\Scripts\python.exe -m "seednode.$m" demo --db (Join-Path $tmp "$m.db")
}
# MVE-05 baseline arm only (no model): use --mode baseline
.\.venv\Scripts\python.exe -m seednode.mve05 demo --db (Join-Path $tmp "mve05-baseline.db") --mode baseline
# MVE-10 fault round on another fresh DB
.\.venv\Scripts\python.exe -m seednode.mve10 demo --db (Join-Path $tmp "mve10-fault.db") --fault-round
```

The deterministic class includes all 425 unit tests, the deterministic demo invocations explicitly listed above, MVE-07/08/09/10 deterministic chains, G-01 failpoints, policy/compute through `g1_node`, and fake-adapter semantic tests. The historical audit also recorded 16 deterministic demo invocations across its validation runs; that historical count is not the number of invocations in the reproduction script above. Real model calls are not in this class.

## 23. Real Model Experiments — Class B (key/network/cost/approval required)

Class B experiments are optional and are not part of the default reproduction workflow. They must only be run with explicit authorization for provider use and associated costs. No real model call is required to reproduce the deterministic results in Class A.

- MVE-05 model arm: `python -m seednode.mve05 demo --db <fresh> --mode model` (one call).
- MVE-06 real semantic ask: `start` an external home, then `ask` with prompt/options/target; one model call per ask.
- `g1_node` semantic ask: `ask --prompt ... --options ... --target ...`; one model call per ask.
- Key: default `Path.home()/.seed-node/model.key`, override `SEED_MODEL_KEY_FILE`; do not commit it.
- Historical application records account for seven model calls in total: one MVE-05 call, one MVE-06 call, one I2 default-prompt call through `g1_node`, and four additional historical call entries. Only three calls have archived primary call records. The remaining four entries have not been independently verified against provider billing records. Treat all real-model results as **limited experimental observations**, not reproducible offline guarantees.

## 24. Evidence That Cannot Be Fully Reproduced from Public Source Alone — Class C

The public repository does not include the internal audit reports, raw model-call ledgers, provider receipts, internal evidence directories, or full G1 acceptance material. Therefore these claims cannot be independently re-derived from public files alone: the seven-call historical total, exact billing, one-off raw model outputs, internal Reviewer/Test Engineer reports, full G1 readiness mapping, internal Task C design and static-review materials, and earlier exploratory evidence. The public repository reports their outcomes only as bounded summaries in [LIMITATIONS.md](LIMITATIONS.md) and this document; it does not claim they are independently reproducible from the public tree.

## 25. Known Reproduction Limitations

- **Windows + Python 3.12 only** for validated runtime/tests; Linux/macOS may require portability work and are not claimed.
- **Source-only**: no `pip install`; use the checkout and `unittest` commands above. Do not expect packaging/PyPI.
- Tests use temporary homes/DBs and may spawn subprocesses; they can take a couple of minutes. Do not run them against real `var/` databases.
- Real model results depend on provider/model/network/keys and are not deterministic; only one default-prompt real semantic call is in the I2 record.
- MVE-02/03 are standalone; `g1_node` does not include them. MVE-10's module is standalone; `g1_node` reproduces multi-round behaviour via MVE-09 tasks.
- No concurrency, crash, power-loss, long-soak, or multi-client tests are claimed. F-1 root cause was unproven; F-2 is an observed audit-retention limitation.
- Tests and examples use `%TEMP%` paths and explicit `--home`; never point demos at `var/` or at a real node home.
