# Release boundaries

**Portfolio scope** — a trusted operator on an isolated workstation using synthetic fixtures or approved public data. The UI and command line support inspecting evidence. Avoid sensitive queries, public ingress and consequential use.

**Production blockers**

- B7 in the final comparison exposed both noon and midnight. The candidate answered noon. Exact provenance passed despite unresolved contradictory evidence. B11–B13 are regression protections with heuristic checks. They cannot establish general entailment or completeness.
- Public strict correctness was 2/6. One previously recovered development question, multi-02, regressed. The small evaluation and provisional labels do not justify extrapolation. Independent reference review remains incomplete.
- Shared bearer tokens, process-local quotas, unauthenticated internal stores, DNS changes between validation and fetch, dependency review and legacy credential rotation require operational work. See [security](SECURITY.md).
- Indexer memory scales with the page and link snapshots. Batch jobs can race, old edges survive, deleted source rows can persist in Elasticsearch and cached results may lag five minutes. No production throughput, restore or availability guarantee has been established.

**Design limits** — keyword pagination is deterministic for unchanged data within the bounded window. AI requires explicit sync. LangGraph routing is caller-selected. The demo model is a test fixture. Live model quality is reported separately.

Future work would require independent evaluation, conflict handling, stronger isolation and operational capacity testing. No further optimization phase is scheduled.
