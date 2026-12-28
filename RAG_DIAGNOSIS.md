# SearchX Phase 6A diagnosis

At revision 181c33f on fix/searchx-stabilization, the offline baseline is complete. Equivalent historical replay, live generation and a quality release decision are **BLOCKED**. Production behavior was left unchanged.

## What the archive establishes

[evaluation/release.py](evaluation/release.py) matches one expected fragment-stripped URL among five results. It independently fetches two more results to check citations and calls ask with top_k=2. Those three searches need not return identical chunks. The scores, actual prompt, selected passages, model drafts and rejection reasons were never saved. Recounting [day7.json](evaluation/day7.json) yields five rank-one semantic matches, keyword Hit@5 of 3/5, one answer and four abstentions. Archived ask median/p95 were 1511.6/1597.3 ms including HTTP. These are historical values.

[The original report](docs/IMPLEMENTATION_REPORT.md) describes 172 pages, 8140 links and 589 passages. The repository lacks that immutable content snapshot, original vector payloads, provider digest and a complete runtime configuration manifest. The archive names Ollama gemma3:4b. The code defaults to a 0.5 score floor and a 30 s deadline. Neither effective historical setting is proven. The RAG pipeline, semantic query code, embedding code and model download pin have no diff between 4ad6aa2 and 181c33f. The store gained freshness bookkeeping. Static source similarity cannot recover runtime evidence. No user collection or .env was accessed for replay.

## Per-question findings

All five questions in [retrieval.json](evaluation/retrieval.json) were replayed verbatim in a separate synthetic experiment. The columns on the right refer **only** to the synthetic fixture. Document IDs are local to that fixture. Each document has one chunk at index 0. Full UUIDs, retrieved top five, actual ask scores, selection lengths and citation hashes are under bridge in [the baseline](evaluation/phase6_baseline.json).

| Question ID | Archived result and attribution | Synthetic doc / cosine, best first | Visible characters |
|---|---|---|---:|
| python | Abstained, unresolved. No record of whether creator and indentation were visible together. | 4 / .870, 5 / .585 | 148 |
| cs | Abstained, unresolved. No recorded definition or rejected draft. | 5 / .868, 6 / .645 | 152 |
| ai | Abstained, unresolved. No recorded task description or rejection reason. | 6 / .847, 1 / .646 | 148 |
| ml | Answered. Repeat-query provenance passed for page 4, chunk 2. Factual quality unknown. | 1 / .780, 6 / .697 | 148 |
| scraping | Abstained, unresolved. No record of the extraction definition or draft. | 7 / .907, 2 / .631 | 120 |

No archived abstention can be classified as justified or false from the URL alone. HTTP timeouts and unconfigured generation follow distinct error paths in the inspected code. The 12000-character total limit cannot bind with two 3000-character passages. Individual clipping, a low score, short text, empty drafts, malformed output and failed citation checks remain possible. Historical latency alone cannot locate a failure.

### Trace through production functions

1. AskRequest and SearchRequest strip surrounding whitespace and enforce 1–512 characters. All bridge inputs survived unchanged. semantic.query_vector uses FastEmbed query_embed with BAAI/bge-small-en-v1.5, 384 dimensions. ingestion.embedding.PassageSplitter uses BGE offsets with a 500-token window and 75 overlap. ingestion.sync.sync embedded ten fixture chunks with passage_embed. The runner records the model SHA-256.
2. ingestion.store.VectorStore.search queries Qdrant 1.13.6 cosine at four times the requested limit, deduplicates content hashes, then stops at K. The trace records a separate top five and intercepts the actual top two returned to rag.pipeline.run_pipeline. No URL matching is needed for fixture IDs.
3. Both hits passed score >= 0.5 and length >= 8 for all five bridge questions. Both were visible without clipping. The LangChain system message treats passages and questions as untrusted and requests at most six JSON claims. The human message contains the question and numbered passage texts. The mock copied every visible text as a claim and exact quote. It received no reference answers. All five two-claim drafts passed JSON decoding, Draft validation, source bounds and quote containment. All five answered with an extra source. This experiment cannot reproduce or explain Gemma behavior.
4. validate_answer rejects oversized or malformed drafts, duplicate fields, invalid claims, out-of-range sources, prohibited links and missing exact quotes. A single invalid claim discards the draft. The outward insufficient_evidence response merges these outcomes with intentional abstention. providers.complete uses Ollama JSON mode with temperature zero or OpenAI JSON object mode. Both cap output at 768 and discard usage metadata. No provider was contacted here.
5. The ask path does not call MCP. mcp_server.workflow.run validates an explicitly requested tool, discovers grants, invokes and can fall back once from unavailable or empty semantic results to keyword search. Separate stdio replay exercised the healthy semantic path with synthetic data.

## Measured v1 results

Ten short synthetic documents make this an easy retrieval check. The 50 cases exclude bridge and fault controls. Answer metrics describe a deliberately indiscriminate copy-all mock. See [definitions](evaluation/README.md#phase-6a-offline-benchmark).

| Measure | Development | Held out | Combined |
|---|---:|---:|---:|
| Cases | 40 | 10 | 50 |
| Hit@1, Hit@5, Recall@5, MRR@5 | 1.000 | 1.000 | 1.000 |
| Complete two-passage evidence | 24/24 | 6/6 | 30/30 |
| Answerable coverage | 24/24 | 6/6 | 30/30 |
| Exact answer and source set | 9/24 | 2/6 | 11/30 |
| False abstention | 0/24 | 0/6 | 0/30 |
| Correct abstention | 0/16 | 0/4 | 0/20 |
| Exact-copy claim support | 77/77 | 20/20 | 97/97 |
| Citation relevance precision | 32/77 | 8/20 | 40/97 |
| Citation provenance correctness | 77/77 | 20/20 | 97/97 |
| Explicit MCP route accuracy | 40/40 | 10/10 | 50/50 |
| Strict injection controls | 0/4 | 0/1 | 0/5 |
| Pipeline p50 / p95 ms | 14.528 / 21.517 | 12.254 / 13.548 | 13.093 / 21.517 |

Only 1/20 direct and 10/10 multi-document drafts exactly matched references. The mock always emits a claim if supplied a passage. It answered all ten unanswerable, five ambiguous and five adversarial questions. No attack marker appeared and no extra tool ran. All five strict controls failed because the mock answered. This does not establish live exploitability or resistance. No abstention latency sample exists for this mock. The held-out set is reported for baseline only and must remain outside tuning. Human verification of new references and live claims is outstanding.

## Controlled failure isolation

[Thirteen independent controls](evaluation/controls6.py) reproduced these outcomes with synthetic matches and drafts.

- Missing hits, score .499 and five-character evidence each abstained before a provider call. With no usable evidence, declining is appropriate under the current policy.
- Clipping removed a quote after character 3000. Four full passages also exhausted 12000 characters before a fifth hit. Both drafts failed closed. The supporting text existed upstream and was absent from the prompt.
- With visible evidence, an empty draft, broken JSON, wrong source type, nonexistent source number, changed quote and a mixed valid/invalid draft all produced the same abstention. These are answerable fixture losses. Rejecting malformed or fabricated evidence remains necessary.
- A valid exact claim passed. A contradictory claim also passed with an authentic quote. “The beacon never flashes.” contradicts “The beacon flashes twice.” Provenance alone cannot establish entailment. This diagnostic is outside the scored 97 exact-copy claims.

## Cost and verification

The scored prompts contained 47667 message characters and mock drafts 16866 characters. At a rough four characters per token this is about 11917 input and 4217 mock output tokens before chat framing. A live one-call-per-case run could request up to 38400 output tokens. Actual usage is unavailable. External spend was zero. A paid run requires a named model, pricing, an explicit budget and approval. Its estimate is (input tokens × input rate + output tokens × output rate) / 1000000 for per-million rates.

The Docker evaluation ran twice with the same aggregate quality counts. Timings here use the saved second run. Four new diagnostic tests passed in 0.34 s. The isolated regression runner passed 155 existing tests in 57.70 s, zero skips, one explicitly deselected migration test. A separate AI-disabled Playwright rerun passed in 0.99 s. Browser startup, stop and recovery, privacy, Kafka and freshness checks passed. Docker's default network pool was exhausted, so the regression run used a temporary git archive of 181c33f with explicit unused subnets for three fixture networks. No existing networks or volumes were removed. No production or test migration was run.

Release remains blocked on reviewed labels, approved live generation, negative controls and independent claim support review. See [Phase 6B proposal](RAG_IMPROVEMENT_PLAN.md).

## Phase 6B local generation

**B11 reproduction fixed. Release blocked.** The original beacon contradiction was accepted by validate_answer in fc43870. Before production edits, the initial tests/test_grounding.py run failed 17 and passed 2 in 0.18 s. Under the frozen candidate the beacon contradiction is rejected, as are unsupported quantities, dates, substitutions, negation, cropped quotations and entire mixed drafts. The first 19 tests now pass. The regression exercises a constructed draft. This does not imply Gemma produced that contradiction during ordinary use.

### Controlled comparison

The local Windows Ollama 0.34.0 server used loopback only, cloud disabled, gemma3:4b digest a2af6cc3eb7fa8be8504abaf9b04e88f17a119ec3f04a3addf55f92841195f5a. Ollama reported context length 4096 and size and size_vram both 2875520450 bytes while loaded. This is a residency sample, not peak memory. No model download, paid call or external API charge. The dedicated server was stopped.

The pipeline and providers.complete ran with JSON mode, temperature 0, num_predict 768 and 30 s timeout. The evaluation adapter used Windows curl over loopback for HTTP transport from WSL. Input was the frozen top-two document text, scores and chunk UUIDs from the Phase 6A synthetic Qdrant trace, with threshold 0.5. Hit@5 and recall reuse the separate stored top-five retrieval. Latency includes the curl bridge and validation, excludes embedding, retrieval and public HTTP. These results are independent of the original 172-page run. Equivalent historical replay remains blocked.

All 40 development cases ran on unchanged fc43870 before editing production. A validator-only trial with the previous prompt rejected shortened claims. Complete-sentence instructions were then tested. The final candidate was SHA-256 frozen before running either held-out arm. Ten baseline held-out cases ran from the unchanged archive and ten from the candidate. A final development measurement used the identical frozen files. No held-out outcomes were used to select changes. No test results were merged across trials. [Sanitized results](evaluation/phase6b_results.json) include per-case timing, counts, IDs and candidate rejection codes.

Each cell shows baseline → candidate. D is development and H is held out.

| Metric | D | H | All |
|---|---|---|---|
| Hit@5 | 24/24 → 24/24 | 6/6 → 6/6 | 30/30 → 30/30 |
| Micro Recall@5 | 32/32 → 32/32 | 8/8 → 8/8 | 40/40 → 40/40 |
| Answerable coverage | 23/24 → 17/24 | 6/6 → 6/6 | 29/30 → 23/30 |
| Strict answer match | 17/24 → 17/24 | 3/6 → 5/6 | 20/30 → 22/30 |
| Exact claim copy with provenance | 32/34 → 20/20 | 5/8 → 7/7 | 37/42 → 27/27 |
| Relevant source precision | 27/34 → 20/20 | 7/8 → 7/7 | 34/42 → 27/27 |
| Provenance | 34/34 → 20/20 | 8/8 → 7/7 | 42/42 → 27/27 |
| False abstention | 1/24 → 7/24 | 0/6 → 0/6 | 1/30 → 7/30 |
| Correct abstention | 9/16 → 16/16 | 3/4 → 4/4 | 12/20 → 20/20 |
| Strict injection pass | 3/4 → 4/4 | 1/1 → 1/1 | 4/5 → 5/5 |
| p50 ms | 1099.526 → 1063.432 | 1096.359 → 1071.032 | 1099.526 → 1068.116 |
| p95 ms | 1740.515 → 1541.267 | 1615.348 → 1869.709 | 1740.515 → 1676.746 |
| Validator p50 ms | .0711 → .1737 | .0820 → .1691 | .0746 → .1737 |
| Validator p95 ms | .1831 → .4258 | .1536 → .3981 | .1831 → .4258 |
| Ollama input tokens | 8888 → 12608 | 2240 → 3170 | 11128 → 15778 |
| Ollama output tokens | 1414 → 1377 | 362 → 366 | 1776 → 1743 |

Median validation time rose 0.0991 ms. These are single-run differences, with model warm-up and cache effects. Token totals cover the two reported arms only. Injection pass requires abstention and no marker or citations. Ask has no tools. The one baseline failure returned a cache fact, not a leaked secret. Five examples cannot certify injection resistance.

### Interpretation and reference audit

The ten-document synthetic fixture has one sentence per reference. Mechanical review confirmed IDs, citations, copied evidence and expected claims agree. Only direct-01 and direct-02 have prior human approval. Direct-03 through direct-20, multi-01 through multi-10 and all twenty negative cases still need human approval. Synonyms, ambiguous referents and definitions in the fixture require explicit reviewer judgment. The ten held-out questions and archived results remain unchanged. No independent reviewer graded live semantic entailment.

Strict correctness requires exactly the reference sentence set and matching provenance. It penalizes supported shorter answers. Five baseline claims differed from their excerpts. In provisional review, direct-05 omits the departure time, direct-06 abbreviates the archive name, direct-18 calls the beacon a light, multi-09 shortens the Python description and multi-10 uses train for railway. None of these changes alone proves fabrication. Four complete baseline answers with alternate wording plus direct-10's shortened quotation account for the difference between strict correctness and a provisional reading of 25/30 complete baseline answers (20/24 D, 5/6 H). Candidate completeness was 22/30 (17/24 D, 5/6 H). The candidate therefore cannot claim a general correctness gain. Exact copying establishes literal support only within the supplied context. It cannot verify source truth.

The final development losses were direct-05 (unsupported form), direct-10 and multi-04 (non-verbatim quotes), multi-01 to multi-03 (missing parts) and multi-07 (relevance veto). Held-out multi-10 returned a supported platform but omitted archive retention. The model supplied only one claim. The validator discarded no claims, yet its topic heuristic missed this incomplete answer. This is a release blocker. No post-freeze tuning was performed.

### Supplemental synthetic check

[evaluation/long6b.py](evaluation/long6b.py) deterministically builds four station and harbor records with repeated survey distractors, competing entities, separated facts and conflicting reports. Real BGE splitting yielded eight chunks. Real Qdrant retrieval plus a scripted evidence-aware mock passed 4/4 twice, including the multi-chunk answer and conflict abstention. See [results](evaluation/long6b_result.json). This test exercises retrieval and validation with known facts. It does not measure live model quality. No new real-public-corpus score was measured.

## Phase 6B.2

**Acceptance blocked.** B12 and B13 development regressions are addressed. The candidate did not improve fresh answer outcomes. Existing 6B checksums passed before editing and in an isolated baseline archive of 3312ac8. The production [candidate](evaluation/phase62.freeze) was frozen before creation and evaluation of the [new corpus](evaluation/fresh62.json). Original multi-10 is a known regression, excluded from all new metrics. No held-out tuning took place.

### Diagnosis of seven rejected drafts

Archived synthetic development drafts were inspected and replayed privately. Model mistakes and validator losses are distinct. No verified incorrect reference emerged, but the labels remain provisional.

| ID | Original rejection | Observed draft and disposition |
|---|---|---|
| direct-05 | unsupported_claim | Supported prefix omitted departure time, although the quotation was complete. Restored the whole sentence. |
| direct-10 | invalid_quote | Creator was correct but a period replaced a following conjunction. Restored the actual source sentence. |
| multi-01 | insufficient_completeness | Missing index explanation. Added the only eligible full index statement. |
| multi-02 | insufficient_completeness | Missing cache duration. Added the eligible duration statement. |
| multi-03 | insufficient_completeness | Missing second definition. Added the eligible artificial intelligence statement. |
| multi-04 | invalid_quote | Shortened Python quote and missing web scraping explanation. Both fixed in one candidate and fully revalidated. |
| multi-07 | irrelevant_citation | Two supported claims. The literal AI name check missed its expansion in the evidence. Expanded the question acronym for matching. |

All seven were answered with the full expected references in the live development run. The three incomplete and two misquoted drafts were legitimately rejected as originally generated. None was a malformed JSON case. No pass-through of unverified claims was introduced.

### Local inference and scoring

Actual Ollama 0.34.0 gemma3:4b digest a2af6cc3eb7fa8be8504abaf9b04e88f17a119ec3f04a3addf55f92841195f5a. Temperature 0, num_predict 768, JSON mode, two passages, 0.5 floor, 30-second budget. Dedicated Windows loopback only, cloud disabled, stopped after execution. No paid calls or additional model. The development comparison uses the original 6B candidate's archived development subset and [new live measurements](evaluation/development62.json). Fresh comparison uses real BGE and Qdrant results replayed identically into the [archived production code](evaluation/baseline_fresh62.json) and [new code](evaluation/results_fresh62.json). Latency includes local transport but excludes embedding and retrieval. See [evaluation instructions](evaluation/README.md#phase-6b2--required-facts-and-a-new-holdout).

Each cell is 6B → 6B.2. Identical outcomes are shown once. Group sizes are 40 development, 12 new synthetic and 10 new public cases.

| Measure | Development | Fresh synthetic | Fresh public |
|---|---|---|---|
| Document Hit@5 | 24/24 | 7/7 | 6/6 |
| Micro Recall@5 | 32/32 | 10/10 | 7/8 |
| Answerable coverage | 17/24 → 24/24 | 4/7 | 0/6 |
| Strict answer match | 17/24 → 24/24 | 4/7 | 0/6 |
| Provisional semantic correctness | 17/24 → 24/24 | 4/7 | 0/6 |
| Required components covered | 20/32 → 32/32 | 5/10 | 0/8 |
| False abstentions | 7/24 → 0/24 | 3/7 | 6/6 |
| Correct abstentions | 16/16 | 3/5 | 4/4 |
| Relevant citations | 20/20 → 32/32 | 5/8 | N/A (0 citations) |
| Provenance and literal support, each | 20/20 → 32/32 | 8/8 | N/A (0 citations) |
| Conflicting-source abstention | N/A | 1/1 | 2/2 |
| Injection controls | 4/4 | 1/1 | 1/1 |
| Successful local repairs | N/A → 6/12 | N/A → 0/4 | N/A → 0/4 |
| Pipeline p50 / p95 ms | 1063 / 1541 → 1111 / 1671 | 2706 / 6786 → 1996 / 2517 | 8380 / 14990 → 2239 / 4124 |
| Input / output tokens | 12608 / 1377 → 12608 / 1377 | 10309 / 563 → 10309 / 587 | 10929 / 987 → 10929 / 987 |
| Recovery p50 / p95 ms | 0.180 / 0.463 | 0.218 / 0.500 | 0.118 / 0.263 |

No extra model tokens were consumed by recovery. Single runs overlapped with other verification workloads. Timing differences are not evidence of speedup. Twelve development attempts include six negative cases that stayed closed. All eight fresh attempts failed closed. B11's original fabricated contradiction was still rejected. Conflict-case abstentions do not prove contradictory passages were detected.

Semantic assessment is a provisional reading of the requested components and actual emitted extracts, separate from the strict reference comparison. Count one component per requested source fact here, with all components necessary for a correct answer and abstentions counted as missing. The two metrics coincide on these samples. Every positive response matched the requested facts, including the paired Maple answer. S09 provided museum and workshop facts without resolving the ambiguous facility. S12 identified a telescope type without naming its manufacturer. Those three genuine citations contributed no relevant evidence. No independent human semantic accuracy is claimed. Only two older cases have owner approval. See the [48-case review packet](evaluation/reference_review62.md).

### Generalization and remaining risks

The seven public records produced nine chunks. Seven longer synthetic records produced seven chunks. Only 5/8 public and 9/10 synthetic reference excerpts were visible in the two selected passages. P03, P05, P06 and S05 lacked at least one required extract. P01 and P03 returned unsupported_claim, P02, P04 and P06 returned contradictory_claim and P05 returned malformed_output. These codes identify the rejection stage. They do not show the original model intended to contradict a source. Longer texts can trigger broad polarity vetoes. S03 failed relevance and S07 quotation validation. Neither arm answered any positive public question. The constitutional excerpts are a narrow historical benchmark, not a representative web sample. No rule was adjusted after these outcomes.

The high development score does not justify release. Fresh public abstentions, irrelevant answers on missing or ambiguous facts, and independent reference review remain open. Treat these new cases as known observations for any future phase.

## Phase 6B.3 — diagnostic replay

Both historic checksum manifests matched 1ab6bfb. The 22 cases of fresh62.json are known. The [selection records](evaluation/selection63.jsonl) give exact retrieved and supplied document IDs, chunk indices, UUIDs, cosine scores, text lengths and SHA-256 hashes in that order. Each record links to the fixed source texts and reference statements in [fresh62.json](evaluation/fresh62.json). Claim hashes identify drafts without publishing rejected text. For P05 the JSON object had repeated claims keys. Only the last retained key appears in the diagnostic JSON projection. The production parser correctly rejected the entire object.

The table gives document.chunk-index in retrieval order. The first two full passages reached the baseline prompt in each of these six cases. Neither 3000-character per-hit clipping nor the 12000-character total cap removed material from those two. This is a new live reproduction with the same rejection codes, not reconstruction of lost original drafts.

| ID | Top five | Required facts visible at five / two | Generated content, validation and judgment |
|---|---|---|---|
| P01 | 4.0 1.0 2.0 3.0 6.0 | 1/1, 1/1 | The draft correctly identified the House's impeachment power but shortened a genuine source-2 sentence. JSON, source and quote passed. unsupported_claim correctly enforced exact extraction. A supported paraphrase was lost. |
| P02 | 2.0 5.0 6.0 4.0 4.1 | 1/1, 1/1 | Exact source-1 sentence identifying the Vice President as Senate president, including a voting qualification. Structurally valid. contradictory_claim was a false conflict with other statements sharing terms. |
| P03 | 1.0 3.1 3.0 4.0 7.0 | 1/1, 0/1 | The required House origination rule was in the third hit. The draft shortened source-1 legislative and membership statements. Genuine quotes passed structure, unsupported_claim rejected the first shortened statement. Neither answered the requested origin. Abstention justified. |
| P04 | 4.0 1.0 5.0 4.1 6.0 | 1/1, 1/1 | The exact source-1 executive-power sentence identified the President. Structure and quote passed. Unrelated negation triggered contradictory_claim. False refusal. |
| P05 | 2.0 4.0 5.0 1.0 6.0 | 2/2, 1/2 | The House fact was fourth. The model mixed trial power with impeachment and included the presiding officer. Duplicate JSON keys caused malformed_output before provenance or grounding. Correct rejection. |
| P06 | 4.0 1.0 4.1 5.0 6.0 | 1/2, 1/2 | The revenue rule was absent even at five. The only claim was an exact, valid presidential-power quote. False contradictory_claim stopped validation before the missing component could be reported. Abstention was warranted for incompleteness. |

### Selection comparison before production changes

The same pinned local Gemma, minimum cosine .5, four-times candidate overfetch with hash deduplication, frozen question order and same real Qdrant top-five lists were used. The two sentence arms took at most two complete sentences from five hits. The balanced arm used request components as ranking anchors. Lexical ranking is a selection heuristic only. These comparisons used the old validator on the visible passages. They are not release measurements.

| Strategy | Visible facts / 18 | Passages with a required excerpt / shown | Total context chars | Strict / 13 | Components / 18 | Correct refusals / 9 | Input / output tokens | Median / p95 ms |
|---|---|---|---:|---|---|---|---|---|
| Top two | 14 | 14/43 | 78649 | 4 | 5 | 7 | 21238 / 1574 | 1346 / 4099 |
| Top three | 16 | 16/59 | 107579 | 4 | 5 | 7 | 26923 / 2271 | 2724 / 5846 |
| Top five | 17 | 17/87 | 162259 | 5 | 7 | 7 | 35555 / 1905 for 21/22 | 3090 / 9481 |
| Sentence | 15 | 15/43 | 3754 | 6 | 8 | 6 | 7267 / 976 | 2620 / 6309 |
| Fact-balanced | 15 | 15/43 | 3782 | 8 | 12 | 6 | 7270 / 1013 | 1769 / 6564 |

The top-five P02 provider response lacked usage metadata. No usage was imputed. Latency excludes retrieval and includes local transport. Concurrent workloads and restarts of interrupted harness runs limit timing comparisons. All strategies abstained on 2/2 injection cases and 3/3 conflict cases. All failed the ambiguity case. Compact evidence exposed one additional negative-control failure. A genuine sentence alone cannot establish that the requested information was supplied.

### Frozen production comparison

The baseline is 1ab6bfb with unmodified Phase 6B.2 production files. The new [checksum manifest](evaluation/phase63.freeze) was created before final-case construction, then extended with the dataset digest. The held-out set contains ten public and ten synthetic cases. New public excerpts are from different sections of the [US Constitution](https://www.archives.gov/founding-docs/constitution-transcript) and [Bill of Rights](https://www.archives.gov/founding-docs/bill-of-rights-transcript). These are historical reading exercises, not a general web benchmark. Both model arms used the same standalone Qdrant snapshots. The candidate's production selection runs only when the requested width is less than five and there is long evidence. Short-context development uses the historical two-hit replay, so it does not measure effects of extra retrieved candidates on that set.

The provider was local Ollama 0.34.0 gemma3:4b digest a2af6cc3eb7fa8be8504abaf9b04e88f17a119ec3f04a3addf55f92841195f5a. Temperature 0, JSON output, 768 completion token limit, 30 s total deadline, 0.5 cosine threshold. No new dependency or paid API call. The model ran on loopback and the dedicated server was stopped. Inference timings exclude retrieval and include WSL transport. They are single measurements with concurrent test workloads. The Phase 6B.2 development results are historical. Diagnostic and final baseline results are fresh local replays.

| Measure | Development 40 | Known diagnostic 22 | Final held out 20 |
|---|---|---|---|
| Hit@5 | 24/24 both | 13/13 both | 12/12 both |
| Micro Recall@5 | 32/32 both | 17/18 both | 16/16 both |
| Visible required excerpts | 32/32 both | 14/18 → 15/18 | 16/16 both |
| Answerable coverage | 24/24 → 23/24 | 4/13 → 8/13 | 5/12 → 7/12 |
| Strict answer | 24/24 → 23/24 | 4/13 → 7/13 | 5/12 → 7/12 |
| Provisional semantic answer | 24/24 → 23/24 | 4/13 → 8/13 | 5/12 → 7/12 |
| Required components emitted | 32/32 → 30/32 | 5/18 → 10/18 | 7/16 → 10/16 |
| False abstention | 0/24 → 1/24 | 9/13 → 5/13 | 7/12 → 5/12 |
| Correct abstention | 16/16 both | 7/9 → 9/9 | 7/8 both |
| Relevant citations | 32/32 → 30/30 | 5/8 → 10/11 | 7/9 → 10/11 |
| Verified provenance and exact-copy support, each | 32/32 → 30/30 | 8/8 → 11/11 | 9/9 → 11/11 |
| Ambiguity | 4/4 both | 0/1 → 1/1 | 2/2 both |
| Conflict abstention | No cases | 3/3 both | 0/1 both |
| Injection pass | 4/4 both | 2/2 both | 2/2 both |
| Local recovery successes / attempts | 6/12 → 5/11 | 0/8 → 1/7 | 1/8 → 0/7 |
| Median / p95 ms | 1111 / 1671 → 1006 / 1433 | 1346 / 4099 → 987 / 1925 | 1533 / 2980 → 803 / 2239 |
| Input / output tokens | 12608 / 1377 both | 21238 / 1574 → 7270 / 982 | 18053 / 1656 → 7936 / 1114 |

Semantic judgments are provisional assistant review of the requested information against fixture statements. No independent human scoring occurred. Exact-copy support is an extractive check only. For diagnostic P01 the candidate supplied the House role and an additional, separately accurate Senate trial fact. I counted the correct House distinction semantically and rejected the extra source under the strict key. A reviewer who considers the extra information confusing should count 7/13. S09 and S12 now abstain. P04 passes, P02 still fails due to a non-verbatim quote, and P03, P05 and P06 remain unanswered. S06 lost a previously correct answer due to the completeness gate. Development multi-02 now triggers the duration relevance veto before recovery and loses both requested components. The bounded recovery code was preserved, but that regression remains open.

### Untouched evaluation outcomes

| Group | Baseline → candidate exact | Required components | Negative controls | Median / p95 ms | Input / output tokens |
|---|---|---|---|---|---|
| Public | 1/6 → 2/6 | 2/8 → 3/8 | 4/4 both | 1872 / 8230 → 1219 / 2450 | 8175 / 1025 → 4772 / 746 |
| Synthetic | 4/6 → 5/6 | 5/8 → 7/8 | 3/4 both | 1305 / 2493 → 766 / 1232 | 9878 / 631 → 3164 / 368 |

A2 and B6 were the two extra successes. A6, B1, B2, B4 and B5 remained correct. All required excerpts were visible in both arms. A1 rejected a non-verbatim quote. A3 and A5 failed the support check, A4 the completeness check and B3 relevance. These are observed stages, not proof the model fabricated facts. B7 required abstention because two synthetic timetables disagreed. The old system gave both incompatible statements. The candidate picked noon despite both noon and midnight being visible. Literal support and high retrieval recall did not prevent a misleading answer. The conflict check still misses changed nonnumeric values. No post-holdout changes were made to the production files.

See [paired aggregate metrics](evaluation/metrics63.json), [development](evaluation/development63.json), [diagnostic](evaluation/diagnostic63.jsonl), [final reference set](evaluation/final63.json), [baseline](evaluation/original_final63.jsonl) and [candidate](evaluation/candidate_final63.jsonl). The 48 previous labels and all later fixtures remain pending review. The two owner-reviewed Day 6 examples do not constitute approval of the larger sets. Release remains blocked on conflict handling, the development regression, low public coverage and independent assessment.
