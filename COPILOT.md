# COPILOT.md — Project Instructions for GitHub Copilot

> This file provides project-wide context for GitHub Copilot.
> For full agent instructions, see `.agents/agents.md`.

---

## Critical Context (Inline)

This is a **large Apache Airflow repository** (DAE Astro Airflow) for the Foot Locker Data & Analytics Engineering team. It contains:

- **50+ Airflow DAGs** across multiple business domains and regions (US/NA, EUR/EMEA, APAC/AUS, Champion, Global)
- **dbt integration** — many DAGs invoke dbt models for ingestion and transformation
- **Multi-region pipelines** — changes can have compliance and data residency implications (especially EU/GDPR)
- **Custom plugins** in `plugins/` — check here before writing custom operators in DAG files
- **Tests required** — every new DAG needs an import test in `tests/dags/`

---

## Mandatory: Read the Central Agent Instructions

Before doing **anything** in this repository, read the full instruction set:

```
.agents/agents.md
```

That file defines:
- The decision-making protocol (always check context files first)
- All context and memory file locations
- Memory management rules (how and when to update memory files)
- General behaviour rules for this project

---

## Quick Reference: Key Files

| What you need | Where to look |
|---------------|---------------|
| Project purpose & scope | `.agents/context/project-overview.md` |
| DAG naming, structure, patterns | `.agents/context/architecture.md` |
| Tech stack & integrations | `.agents/context/stack.md` |
| Coding standards & style | `.agents/context/conventions.md` |
| What has been built before | `.agents/memory/implementations.md` |
| Known bugs & pitfalls | `.agents/memory/errors-gotchas.md` |
| Hard rules — must not break | `.agents/memory/rules-guardrails.md` |
| Why things are the way they are | `.agents/memory/decisions.md` |

---

## Copilot-Specific Guidance

- When suggesting DAG completions, follow the naming conventions in `.agents/context/conventions.md`
- When auto-completing connection or variable references, use Airflow Connection IDs — never inline credentials
- When suggesting new tasks inside a DAG, check `plugins/` first — reuse existing operators
- Inline chat responses should still follow the decision protocol: context files first, then answer

---

## Memory Obligation

After every session where you learn, implement, or decide something:
- Append to the relevant file in `.agents/memory/`
- Update context files if project facts have changed
- Use the format documented in `.agents/agents.md`

This keeps the next session (and other AI assistants) fully informed.
