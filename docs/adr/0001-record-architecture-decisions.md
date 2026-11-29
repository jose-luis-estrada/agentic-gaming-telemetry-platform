# 0001. Record architecture decisions

- Status: Accepted
- Date: 2026-11-28

## Context
Design choices in this project (versions, catalog, boundaries) are made by an agent and a human
Lead over many sessions. Without a durable record, the reasoning is lost and decisions are
re-litigated.

## Decision
We record significant decisions as ADRs in `docs/adr/`, using the lightweight Nygard format with the
sections in `template.md` (Status, Context, Decision, Alternatives, Consequences, Verification).

- Files are named `NNNN-short-title.md` with four-digit numbers assigned sequentially, never reused.
- Each new ADR is added to the index in `docs/adr/README.md`.
- An accepted ADR is not rewritten. To change a decision, write a new ADR and mark the old one
  `Superseded by NNNN`. Typo and link fixes are fine.

## Alternatives
- Decisions only in the spec: the spec is a snapshot and does not track change over time.
- Decisions only in PR descriptions: hard to find and not versioned with the code.

## Consequences
A small writing cost per decision, in exchange for a searchable history that supports the
evidence log.

## Verification
This ADR, the template, and the index exist in `docs/adr/`.
