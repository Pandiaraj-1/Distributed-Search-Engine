# Phase 6B — original proposal and implementation record

The original proposal below predates the controlled Phase 6B approval. Base decisions on development controls. Keep the ten held-out cases frozen and out of prompt iteration. The four historical causes remain unresolved.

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

## Phase 6B decision and stopping point

| Approach | Decision |
|---|---|
| Complete sentence extraction | Selected. Exact sentence identity directly prevents substituting a new proposition for the quotation. Emit the original quote even for a recognized frequency paraphrase. No extra model or dependency. False refusals and context limitations remain. |
| Local natural language inference | Deferred. It could support more paraphrases but would need a licensed, separately pinned model, deployment capacity and validation of numeric reasoning, calibration, negation and adversarial robustness. No local accuracy or resource claim is made. |
| Second generation judge | Deferred. Additional latency, correlated mistakes, confidentiality risks and possible provider charges. |
| Similarity or lexical overlap alone | Rejected for support. Contradictory sentences can have nearly identical terms. Topic and attribute checks only veto after extraction. |

The measured partial answers and seven development negative errors justified stronger sufficiency instructions and fail-closed checks. No changes to minimum score, chunking, context caps, ranking, authentication or MCP routing. The controls reproduced clipping but the short live corpus did not justify changing context budgets.

The frozen candidate still misses a held-out compound requirement. Preserve that result. Any future change needs fresh development controls and a new independent evaluation set. Prioritize an explicit question-part coverage rubric, semantic approval of provisional labels, and a review of excessive abstentions. Do not tune against individual held-out failures. No Phase 7 release recommendation.

## Phase 6B.2 — B12 and B13 decisions

The known multi-10 failure is now a regression. It is excluded from both development metrics and fresh evaluation. The old frozen files and results remain historical. A checksum manifest identifies the new production candidate.

- A deterministic English parser recognizes explicit conjunctions, lists, punctuation and comparison phrases. It records distinguishing subject words and requested attribute types. Repeated subjects alone cannot satisfy a distinct time, quantity or price requirement. Each recognized part needs a matching verified sentence. One sentence may supply several facts. The checks are conservative vetoes. They cannot prove entailment or resolve arbitrary references.
- A second model call for decomposition or regeneration would introduce extra tokens, deadlines and potentially fabricated requirements. Development drafts already had adequate evidence. Local selection was sufficient to test recovery without this added risk. No extra retrieval, model, external service, tool authorization or prompt change was required.
- On eligible support, quotation or completeness failures, try one local repair. Preserve each claim or extend a sufficiently long exact prefix to a unique visible sentence in the same source. Only add a missing component when exactly one sentence qualifies with sufficient matching anchors or attributes. Do not invent or drop a claim. Revalidate the entire candidate through the original grounding rules, relevance and coverage. Failures abstain. The single configured pipeline deadline covers retrieval, generation, validation and recovery. A worker already running may finish after cancellation.
- General JSON repair and unbounded prompt retries remain excluded. A genuinely malformed draft, missing source, contradiction or model abstention remains closed. Acronym expansion is applied only for matching requests, leaving retrieved text unchanged. The minimum similarity remains 0.5.

This design is English-specific. Unknown attributes, nested clauses, shorthand, implicit comparisons and multiple values sharing an entity can defeat decomposition. Complete source text can still be misleading out of context. No automatic release authorization follows from a development score.

## Phase 6B.3 — bounded evidence selection

The exposed 22-case experiments support component-balanced sentence selection for long passages as a candidate. It matched 8/13 answer keys compared with 4/13 using two whole passages, at 7270 versus 21238 recorded prompt tokens. The experiment lost one correct refusal. Top five had the best visibility (17/18) but only 5/13 strict matches and more context. See [diagnostic measurements](RAG_DIAGNOSIS.md#phase-6b3--diagnostic-replay).

The safety constraint is to check both the supplied extract and its original source, including conflicts that ranking might otherwise hide. Keep score and byte/character budgets, original sentence boundaries, source identity, no free-form rewriting, one local recovery at most and no additional tools. Negative tests cover attribution, dates, locations, quantities, duration, ambiguity and unrelated polarity. The known diagnostic set cannot be used as an untouched final benchmark.

For a portfolio demonstration separate retrieval, evidence display and answer validation, show abstentions, disclose known limits and avoid factual reliability claims. Production needs independently reviewed data and measured performance across domains.

### Stopping decision

This is the last planned optimization. The frozen version answered two additional held-out questions and used fewer prompt tokens, but did not solve contradictory timetable values or consistently answer public-document questions. No additional tuning is authorized. A portfolio demo can show keyword search, authenticated semantic retrieval, citation inspection, bounded MCP calls and evidence limitations using public fixtures. Label AI answers experimental and include a refusal and a known failure. Production readiness remains blocked. Any future changes require explicit review and new independent evaluation.
