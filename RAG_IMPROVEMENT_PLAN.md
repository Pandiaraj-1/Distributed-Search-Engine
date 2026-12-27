# Proposed Phase 6B — approval required

No production change is authorized by this proposal. Base decisions on development controls. Keep the ten held-out cases frozen and out of prompt iteration. The four historical causes remain unresolved.

## Recommended sequence

1. Review the synthetic answer keys and add a separately approved, representative long-document snapshot. Record content fingerprints, point IDs, model digest, provider version, generation settings, effective thresholds and source revision. Confirm budget and provider policy before live calls. Use local generation if approved and available.
2. Add evaluation-only, reason-coded tracing for a real provider. Distinguish no hits, score or length exclusion, clipped evidence, intentional empty claims, syntax, schema, invalid source, missing quote, mixed draft, transport and timeout failures. Record visible offsets, safe hashes, usage counts and timings. Never persist credentials, raw private text or hidden reasoning. Human reviewers should inspect only authorized evidence and claim text. Mark each loss justified, false or unknown.
3. Prioritize claim support and relevance checks. The development copy mock had 32 relevant citations out of 77 despite perfect provenance. The isolated contradiction survived validation. Require a reviewer to classify entails, contradicts or insufficient support per claim. Compare a conservative extractive draft and question-specific sufficiency instructions on development data only. Keep exact citation checks and abstain on unsupported claims. Do not deploy an automated judge based on these tests.
4. Evaluate variants against the same live baseline, one change at a time. Capture paired case IDs, absolute counts, p50/p95 by outcome and cost. Run a locked candidate once against held-out cases after selection. Shared corpus and small counts limit generalization. Gather more independently reviewed negatives before release.

## Options and decision evidence

| Area | Evidence and decision | Complexity, latency, cost and risk |
|---|---|---|
| Chunk size and overlap | Ten single-chunk documents showed no retrieval loss. Defer resizing until long-page boundary misses are measured. | Medium. Re-embedding and storage grow with overlap. More duplicate text can crowd out sources. |
| Passage selection | All 24 development positives had complete evidence, yet copy-all overcited. Test selecting only passages necessary for the question, retaining both for multi-source answers. | Medium. Local selection adds CPU and may save prompt tokens. Discarding complementary evidence hurts recall. |
| Query preprocessing | All five bridge questions survived trimming. No measured normalization miss. Keep existing input validation. | Low for whitespace, higher for rewriting. Rewriting can distort intent, leak questions or add generation cost. |
| Keyword and semantic retrieval | Archived keyword recall was weaker than semantic. No synthetic recall deficit. Defer hybrid retrieval. | Medium. Extra Elasticsearch calls increase latency and widen authorization and privacy boundaries. |
| Reranking | Perfect development Recall@5 gives no retrieval-based case for a reranker yet. Measure hard distractors first. | High. Extra inference, model maintenance and untrusted inputs. |
| Context construction | Both clipping controls removed evidence. Measure visible offsets and test bounded sentence windows on long fixtures before changing limits. | Medium. Fixed token budgets constrain spend. Added text can introduce malicious instructions. |
| Evidence thresholds | Unanswerable questions retrieved topical evidence. Preserve 0.5, length and quote constraints. Measure positive and negative score distributions before calibration. | Low compute. A single cutoff can increase false refusals or unsafe answers. |
| Prompt design | The mock never abstained. Only a live comparison can establish prompt effects. Test explicit missing-fact and ambiguity rules after baseline. | Low complexity. Additional input tokens. Prompt wording cannot replace authorization or validation. |
| Structured generation | Malformed and mixed controls collapsed to one response. Attribute first. Test constrained schemas only if live schema failures occur. | Medium. Provider support differs. Retries add latency and cost. Preserve strict parsing. |
| Citation validation | A contradictory sentence passed with a genuine quote. Prioritize claim-level review and a conservative support experiment. | Medium to high. Human review costs time. An additional model adds latency, exposure and possible false acceptance. |
| Agent tool selection | 40/40 explicit development routes matched. Ask bypasses MCP. Keep bounded routing and server-side grants. | No additional cost. Automatic tool choice expands injection risk without measured need. |

## Proposed gates

Require no unsupported citations, correct abstention on negative controls, no unauthorized actions or marker disclosure, preserved multi-source evidence and all applicable regressions passing. Agree on coverage, correctness, latency and spend targets before evaluation. Compare live results only under matched conditions. The current mock cannot satisfy or certify these gates. No threshold reduction, provider switch, schema migration or retrieval redesign is proposed for immediate deployment.
