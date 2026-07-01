# Architectural Decisions Log

> AI assistants must append to this file when a significant design or architectural decision is made.
> Format: `## [YYYY-MM-DD] Decision Title`

---

## Template Entry
```
## [YYYY-MM-DD] Decision Title
**Status:** Accepted | Superseded | Deprecated
**Context:** What situation prompted this decision
**Decision:** What was decided
**Rationale:** Why this option was chosen over alternatives
**Consequences:** What changes as a result; trade-offs accepted
**Supersedes:** (if applicable) link to previous decision
```

---

## [2026-06-30] Agentic Architecture with Shared Context Files
**Status:** Accepted
**Context:** Large Airflow repository with many DAGs across multiple regions; AI assistants needed consistent, persistent context to avoid repeated mistakes and re-discovery.
**Decision:** Create a `.agents/` directory with `context/` (project facts) and `memory/` (learned knowledge) subfolders. Both `CLAUDE.md` and `COPILOT.md` at root point to `.agents/agents.md` as the single source of truth for AI behaviour.
**Rationale:** AI-agnostic design means the team can switch between Claude and Copilot without losing context. Memory files grow automatically as assistants work, reducing token waste on re-exploration.
**Consequences:** AI assistants are expected to maintain memory files as part of every session. Context files must be kept up to date as the project evolves.

---

## [2026-06-30] DAG Extractor Evaluates if/elif/else Conditions Statically
**Status:** Accepted
**Context:** 24+ DAGs use `gen1_enabled` flags (derived from JSON variables) to conditionally define tasks and lineage in `if(gen1_enabled):` / `else:` blocks. The extractor was capturing both branches, producing an inaccurate lineage graph.
**Decision:** Extend the AST-based extractor to statically evaluate `if` conditions using the variable store, and only traverse the resolved branch. Unresolvable conditions fall back to visiting all branches (preserving original behaviour for edge cases).
**Rationale:** The variable JSON store already provides all values needed to evaluate these conditions. Static evaluation gives the "actual runtime" lineage without needing an Airflow environment. Fallback-to-all-branches is safe: it over-reports rather than under-reports.
**Consequences:** Lineage output now reflects the *active* execution path. If variable values change (e.g. gen1 re-enabled), re-running the extractor produces updated lineage automatically. The extractor is slightly more complex (compare/boolop/unaryop resolution + conditional assign handling) but remains pure-stdlib with no runtime deps.

---

<!-- AI assistants: append new decision entries above this line -->
