# Seed Node — Project History

**Project:** Seed Node  
**Generation:** G1  
**Current Public Version:** 0.1.0-public-rc1  
**Copyright:** 2026 Liulei  
**License:** Apache License 2.0  
**Project Status:** Experimental Research

---

## 1. The Beginning: A Different Question About AI

Seed Node began with a question that goes beyond building another conversational AI application:

**Can we create an intelligent node that persists over time, accumulates experience, organizes capabilities, takes actions, and changes its future behavior through feedback?**

Most conventional AI applications are organized around individual requests. A user submits an input, a model produces an output, and the interaction ends or remains within an application-managed conversation.

Seed Node explores a different direction.

Instead of treating intelligence as a sequence of isolated model responses, the project investigates an enduring computational entity with its own runtime, state, memory, decision processes, and ability to interact with its environment.

The long-term research vision is an open-ended intelligent node that can:

- Persist across application restarts.
- Maintain and use accumulated information.
- Interpret needs and available context.
- Organize and combine capabilities.
- Select and execute actions.
- Observe outcomes and process feedback.
- Improve future decisions through experience.
- Maintain and revise an internal representation of its own capabilities and state.

These are research objectives, not claims that all such capabilities have already been achieved.

## 2. The Research Vision

The project gradually developed around the idea that an intelligent node should not be reduced to a model invocation or an Agent prompt.

A model can provide semantic reasoning. An external tool can provide an operational capability. A Harness can provide an execution environment.

However, the node itself must own the continuity and organization of its behavior.

This led to several conceptual distinctions:

### 2.1 The Node as the Persistent Subject

The node is intended to be the enduring computational subject.

Its identity and accumulated state should not depend on a single model response or a temporary execution session.

### 2.2 Process, Mechanism, and Relation

Three concepts became important in the project's architectural thinking:

- **Process:** An enduring entity or context in which state and activity accumulate.
- **Mechanism:** An organized capability or procedure through which the node operates.
- **Relation:** A connection between entities, capabilities, information, and activities.

These concepts provide a way to reason about the system beyond a conventional request-response architecture.

Their full generalization remains a research question.

### 2.3 Capabilities as Resources

Models, tools, and execution environments are treated as capabilities that a node may use.

They are not intended to define the identity of the node itself.

This distinction is important for long-term research into capability substitution, composition, and evolution.

## 3. From Concepts to Engineering

The project did not begin with a fully implemented autonomous system.

It progressed through a sequence of engineering foundations and experiments.

### 3.1 Establishing the Engineering Foundation

The initial engineering work focused on creating a reliable foundation rather than immediately attempting complex autonomous behavior.

Important areas included:

- Python-based project structure.
- SQLite-backed persistence.
- Runtime abstractions.
- Capability and model adapter protocols.
- Deterministic tests.
- Explicit state and lifecycle management.

The objective was to establish a system that could be inspected, tested, and extended incrementally.

### 3.2 Runtime and Persistence

Subsequent engineering introduced more explicit runtime and lifecycle concepts.

The work included:

- Runtime instances and persistent identity.
- Schema evolution.
- Windows file-locking considerations.
- Startup and shutdown behavior.
- Heartbeat and runtime state.
- Recovery of abnormal runtime states.
- A minimal cognition contract.
- Cognition service foundations.

An important engineering principle emerged:

**Persistent intelligence requires more than persistent conversation history. It requires explicit ownership of state, lifecycle, and recovery behavior.**

The implemented mechanisms have specific tested boundaries. They should not be interpreted as general guarantees against every form of process crash, operating-system failure, or power loss.

## 4. Experimental Development: MVE Series

The project used a series of Minimum Viable Experiments (MVEs) to test individual capabilities.

These experiments were intended to replace architectural assumptions with observable behavior.

The following summarizes the principal experimental milestones.

### MVE-01 — Feedback Changes Future Selection

Demonstrated that feedback could change a subsequent selection and that the resulting effect could persist across restart.

### MVE-02 — Persistent Need

Demonstrated that failed feedback could form a persistent Need and that subsequent decisions could be influenced by Need Memory.

This capability has not yet been fully integrated into the main `g1_node` execution path.

### MVE-03 — Information Gap and Observation

Demonstrated that an information gap could trigger a deterministic query action, with the resulting observation persisted and influencing later decisions.

This capability has not yet been fully integrated into the main `g1_node` execution path.

### MVE-04 — Policy Memory

Demonstrated that persisted policy information could change selection behavior across restart, and that resetting the policy could restore the default behavior.

### MVE-05 — Semantic Model Integration

Demonstrated a real semantic model invocation through the model integration path, with the returned result influencing a selection.

This was an experimental integration, not evidence of general autonomous reasoning.

### MVE-06 — Independent Node Lifecycle

Demonstrated an independent node command-line lifecycle, including persistent Process identity and state.

### MVE-07 — Capability Composition

Demonstrated the acquisition, testing, and composition of capabilities to produce a computed result.

### MVE-08 — Capability Provider Replacement

Demonstrated replacement of a transform provider within the same Process.

The observed result changed from 14 to 15, and rollback restored the result to 14.

A failed replacement did not change the active provider.

### MVE-09 — Feedback-Driven Capability Improvement

Demonstrated an experimental learning chain in which failed feedback led to candidate testing, selection of an improved provider, and an updated self-model revision.

The resulting behavior persisted across restart.

### MVE-10 and Further Integration

MVE-10 and broader integration and acceptance work remain separate from the completed experimental milestones described above.

No completed MVE should be interpreted as proof that the entire G1 architecture has been accepted.

## 5. Engineering Reliability and Transactional Integrity

As the experiments became more complex, the project encountered an important engineering question:

What happens when a multi-step learning operation fails partway through?

The G-01 work addressed a partial-commit risk in the MVE-09 learning chain.

The implementation was changed to use a single SQLite transaction boundary for the relevant operation.

Fault-injection experiments demonstrated rollback across the tested application-level failure points.

The scope of this result is deliberately limited.

It does not establish guarantees for concurrent execution, forced process termination, operating-system crashes, power loss, or every possible SQLite commit failure.

This work reinforced an important project principle:

**A learning mechanism must be evaluated not only by whether it can change behavior, but also by whether its state transitions remain internally consistent under failure.**

## 6. Integration into g1_node

The project subsequently introduced the `g1_node` execution path as an effort to bring selected capabilities into a more coherent node-level runtime.

The integration reuses selected helpers from earlier MVE implementations and integrates the MVE-04 policy mechanism.

It also establishes a more explicit lifecycle and request-processing path.

However, the integration is incomplete.

In particular:

- MVE-02 and MVE-03 are not fully integrated into `g1_node`.
- MVE-10 is not established as a completed integrated capability.
- Real external tool execution and Grant enforcement are not implemented as completed node capabilities.
- The full experimental learning chain has not been accepted as a general production mechanism.

The distinction between an independently demonstrated experiment and an integrated node capability is maintained throughout the project documentation.

## 7. Failures, Corrections, and Lessons

Seed Node has not progressed through a perfectly linear development process.

The project involved repeated design reviews, implementation corrections, test expansion, and revisions to earlier assumptions.

Several lessons have become central to the engineering approach.

### 7.1 Architecture Must Be Tested

An architectural concept is not an implementation result.

The project increasingly relied on deterministic experiments to establish what a mechanism actually does.

### 7.2 Experiments Must Have Explicit Boundaries

A successful experiment proves only what its setup, execution, and observations support.

It does not automatically establish a general system capability.

### 7.3 Integration Is Different from Demonstration

A mechanism that works in an independent experiment is not necessarily integrated into the primary node runtime.

The project explicitly distinguishes these states.

### 7.4 Failure Behavior Matters

Persistence, rollback, lifecycle management, and recovery are part of the system's behavior, not secondary implementation details.

### 7.5 Documentation Must Reflect Reality

The project has deliberately adopted conservative status descriptions.

Unimplemented, partially verified, experimentally verified, and accepted capabilities must not be presented as equivalent.

These principles are intended to remain part of the project's development culture.

## 8. Preparing the First Public Release

After the experimental and engineering work had reached a meaningful milestone, the project entered a public-release preparation phase.

The objective was not to present G1 as a finished autonomous intelligence system.

Instead, the objective was to publish a reproducible research-engineering snapshot with its source code, tests, documentation, and explicit limitations.

The preparation included:

- Reviewing the public source tree.
- Removing personal environment dependencies.
- Establishing Apache License 2.0.
- Rewriting and expanding project documentation.
- Establishing source-only distribution instructions.
- Adding automated test workflow configuration.
- Creating a release manifest.
- Verifying the public candidate independently.
- Preserving the original engineering snapshot.

The candidate underwent local verification, including 425 passing unittest tests on Windows with Python 3.12.14.

Deterministic experiment invocations were also verified.

These results describe the tested release candidate and environment. They do not establish universal platform compatibility or production readiness.

## 9. First Public Release

Seed Node G1 `0.1.0-public-rc1` became the project's first public release.

**Repository:**

https://github.com/Stone-liulei/Seed-Node

**Release:**

https://github.com/Stone-liulei/Seed-Node/releases/tag/v0.1.0-public-rc1

The release is published as a Pre-release under the Apache License 2.0.

It represents an important transition:

Seed Node is no longer only an internal research-engineering effort. Its source, experiments, architecture, and known limitations are now available for public inspection.

The remote GitHub Actions runs associated with the release failed with zero jobs. Their root cause was not established.

Therefore, remote CI success has not been demonstrated.

The public release records this limitation rather than claiming a successful remote CI result.

## 10. Current Status: An Open Research Engineering Project

The first public release is a milestone, not a declaration of completion.

At this stage:

- G1 is **NOT ACCEPTED** as a completed system.
- MVE results remain experimental evidence.
- Some experimentally demonstrated mechanisms are not integrated into `g1_node`.
- Real external action execution and Grant enforcement remain incomplete.
- Windows Task C acceptance remains incomplete.
- Concurrency, operating-system crash, and power-loss guarantees have not been established.
- Production readiness is not claimed.

The current implementation and its limitations are described in:

- `ARCHITECTURE.md`
- `EXPERIMENTS.md`
- `LIMITATIONS.md`
- `CHANGELOG.md`

These documents should be consulted for the precise scope of current behavior.

## 11. The Road Ahead

The long-term direction remains the investigation of a persistent intelligent node that can accumulate experience, organize capabilities, act in an environment, and improve through feedback.

Future work may include:

1. Completing and validating the remaining G1 engineering and integration tasks.
2. Strengthening runtime lifecycle and recovery behavior.
3. Integrating Need and Observation mechanisms into the primary node path.
4. Establishing explicit and safe external action and permission mechanisms.
5. Expanding deterministic experiments for learning and capability evolution.
6. Improving platform reliability and failure testing.
7. Exploring more general Process, Mechanism, and Relation models.
8. Investigating how a node can maintain and revise a useful self-model.

These are research directions and engineering objectives, not committed delivery dates or completed capabilities.

The project will continue to distinguish implemented behavior from proposed behavior.

## 12. An Invitation to Developers and Researchers

Seed Node is an open research-engineering project.

We welcome developers and researchers interested in:

- Persistent AI systems.
- Agent runtime architecture.
- Long-term memory and state management.
- Feedback-driven learning.
- Capability composition and replacement.
- Reliable execution and recovery.
- Experimental methods for evaluating intelligent systems.

Contributions, technical questions, criticism, and alternative approaches are welcome.

Please read `CONTRIBUTING.md` before proposing changes.

We particularly value contributions that are:

- Small and independently reviewable.
- Supported by reproducible tests.
- Explicit about assumptions and limitations.
- Consistent with the project's engineering boundaries.

The project does not ask contributors to accept its architectural assumptions without examination.

We invite them to inspect the implementation, reproduce the experiments, challenge the design, and help determine what works and what does not.

---

## Closing

Seed Node began with a question about the possibility of an enduring intelligent node.

It has progressed through conceptual exploration, architectural design, engineering implementation, experimental validation, failure analysis, and its first public release.

The system remains incomplete.

That is precisely why its development history, implementation, experiments, and limitations are being made public.

**The goal is not to claim that the problem has been solved. The goal is to make the exploration real, inspectable, reproducible, and open to others.**

**Seed Node — An Open Research Journey.**
