# Agent Instructions — DAE Astro Airflow

> This is the **central instruction file** for all AI assistants working in this repository.
> Both `CLAUDE.md` and `COPILOT.md` reference this file.

---

## Prime Directive

**Before answering any question or making any decision, always consult the context files first.**

The context and memory files in this directory are the ground truth for this project. They take precedence over general AI knowledge when there is a conflict.

---

## Decision-Making Protocol

When a question is asked or a decision needs to be made, follow this order:

1. **Read relevant context files** in `.agents/context/` — understand the project's architecture, stack, and conventions
2. **Check memory files** in `.agents/memory/` — check for known errors, past decisions, and guardrails
3. **Apply the rules** — respect guardrails and conventions before generating any code or answer
4. **Respond** — with context-grounded output
5. **Update memory** — if new knowledge was gained, update the appropriate memory file immediately

---

## Context Files (Read First)

| File | Purpose |
|------|---------|
| `.agents/context/project-overview.md` | What this project is, its purpose, teams, and scope |
| `.agents/context/architecture.md` | DAG structure, folder layout, naming conventions, pipeline design |
| `.agents/context/stack.md` | Technology stack, versions, integrations, and infrastructure |
| `.agents/context/conventions.md` | Coding standards, style rules, DAG patterns, and best practices |

---

## Memory Files (Check & Update)

| File | Purpose |
|------|---------|
| `.agents/memory/implementations.md` | Completed work, patterns implemented, key code decisions |
| `.agents/memory/errors-gotchas.md` | Known bugs, tricky edge cases, pitfalls to avoid |
| `.agents/memory/rules-guardrails.md` | Hard rules, things that must never be done, critical constraints |
| `.agents/memory/decisions.md` | Architectural decisions, rationale, trade-offs recorded |

---

## Automatic Memory Management

AI assistants **must** self-update memory files during every session. Rules:

- **After implementing something** → append to `implementations.md`
- **After encountering an error or unexpected behavior** → append to `errors-gotchas.md`
- **After establishing a rule or constraint** → append to `rules-guardrails.md`
- **After making an architectural or design decision** → append to `decisions.md`
- **When context files become stale** → update the relevant `.agents/context/` file

Format for all memory entries:
```
## [YYYY-MM-DD] Short Title
**Context:** What was being worked on
**Finding:** What was learned / implemented / decided
**Impact:** What this affects going forward
```

---

## General Behaviour Rules

- Never modify DAGs without understanding the full dependency chain
- Never hardcode credentials or connection strings
- Always check `errors-gotchas.md` before attempting a fix that has been tried before
- This is a **large multi-region Airflow repository** — changes can have broad impact; scope changes narrowly
- When unsure about a region-specific pattern (US, EUR, APAC, EMEA, AUS), check `architecture.md` first
