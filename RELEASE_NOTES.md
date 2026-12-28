# SearchX AI v2.0.0-beta.1 · Phase 7 release review

**Portfolio GO** for an isolated, operator-led demonstration with synthetic or approved public data. **Production NO-GO.** This is a proposed prerelease. No tag or release has been created.

## What was verified

The source baseline is 5ab310e on fix/searchx-stabilization. Compared with original main c697774, the implementation adds optional semantic retrieval, experimental cited answers, scoped MCP tools, explicit LangGraph routes, browser integration and regression coverage. B01–B10 have local fixes. B11–B13 have bounded protections with known failures. Phase 7 changes documentation only.

- All six SHA-256 entries in evaluation/phase63.freeze matched. Clean local Git clones used the existing Python environment, browser and Docker build cache. Only the temporary fixture network IPAM was adjusted to avoid exhausted pools. This verifies clean source and storage, not a cold network installation.
- Local `bash ci/verify.sh` completed with **230 passed in 64.78 s**, zero failed, skipped or deselected. The extra AI-off browser rerun passed in 1.22 s. A separate selection test rerun passed 23 in 0.34 s. Neither rerun adds unique cases.
- Temporary PostgreSQL 14 with tmpfs covered migration and transaction recovery. Kafka redelivery, link uniqueness, ranking, cache privacy, six increments, vector synchronization, updated MCP content, bounded grounding and authorized routes passed. Chromium exercised missing, running, stopped and restored AI with a scripted provider. Qdrant loss was detected.
- PostgreSQL and Elasticsearch outages returned 503 in 0.004 and 2.003 s. Redis loss returned degraded 200 in 2.003 s. Recovery returned healthy 200 in all three cases. Timings are observations on one host.
- [Hosted SearchX checks](https://github.com/Pandiaraj-1/Distributed-Search-Engine/actions/runs/52226581754) succeeded on 5ab310e. The workflow uses read-only repository permissions, Python 3.11, Playwright and Compose. Recheck both PR heads and merged main before tagging.
- [Demo](DEMO.md) ran against a second clean fixture. The first attempt assumed ID 1 and received not_found. Using the actual semantic page ID 2 succeeded. The Neptune example abstained. A separate production Ask smoke test against installed Ollama returned “Python is a programming language.” with the same page ID. No external model charges. No real-site crawl or legacy upgrade was performed.

## Evidence and risk

The [frozen comparison](evaluation/metrics63.json) used local gemma3:4b and identical retrieval pools. Strict matches moved from 5/12 to 7/12 on 12 answerable questions. Public 2/6, synthetic 5/6, correct abstention 7/8, provenance 11/11 and relevance 10/11. Across all 20 questions, input tokens fell from 18,053 to 7,936 and output from 1,656 to 1,114. Provisional references, the B7 timetable error and multi-02 regression preclude a production claim. See [known limitations](KNOWN_LIMITATIONS.md).

**Portfolio blockers** — none found within the stated boundary. Exclude the pre-existing untracked filename beginning with a colon from staging. Never distribute local environment files, resolved Compose output or historical secrets. Earlier tracked credentials must be treated as compromised. Use only newly generated credentials.

**Production blockers** — no general entailment guarantee, no independent sign-off on most labels, no multi-user isolation and incomplete dependency assurance. Internal stores rely on network trust. The crawler validates addresses and redirects but cannot pin DNS across checks. Require controlled egress before real crawling. Treat public queries as visible to the browser. The server limits and sanitizes requests, disables raw proxy access logs and uses distinct tokens. No authorization bypass was observed in the reviewed paths.

**Audit limits** — checked current source, Git diff scope, Python syntax, Compose bindings, route policy, model and MCP boundaries, logging, tracked artifacts and common key patterns. Python dependency checks passed. Dependabot alerts returned HTTP 403 disabled. No comprehensive CVE, historical secret or penetration audit. Review the Node 18 build stage, floating image tags and transitive dependencies before broader use. Legacy databases and existing credentials were outside this review.

## Pull requests and publication

1. **Stabilize SearchX and document experimental AI** — fix/searchx-stabilization into feature/searchx-ai. Review database reliability, freshness, bounded ranking, privacy, optional routing and grounding protections. Include the verified results above. No upgrade or cleanup is authorized.
2. **Publish SearchX AI as a local portfolio beta** — feature/searchx-ai into main. Preserve independent keyword search. Include the synthetic demo, provisional benchmark, limitations and production NO-GO. Require owner review and passing checks on each PR.

Owner-only sequence below. Run each block separately after review. Use a clean checkout for publication. Keep the unrelated untracked file out of the commit.

```bash
git branch --show-current
git status --short
git diff --stat c697774
sha256sum -c evaluation/phase63.freeze
git add -- README.md ARCHITECTURE.md DEPLOYMENT.md DEMO.md RELEASE_NOTES.md KNOWN_LIMITATIONS.md PORTFOLIO.md SECURITY.md CHANGELOG.md agent_service/README.md agent_service/RAG.md frontend/README.md mcp_server/README.md
git diff --cached --check
git diff --cached
git commit -m "docs: prepare SearchX AI v2.0.0-beta.1 portfolio release"
git push origin fix/searchx-stabilization
gh pr create --base feature/searchx-ai --head fix/searchx-stabilization --title "Stabilize SearchX and document experimental AI" --body-file RELEASE_NOTES.md
gh pr checks fix/searchx-stabilization --watch
```

Approve and merge the first PR on GitHub. Then open the second.

```bash
gh pr create --base main --head feature/searchx-ai --title "Publish SearchX AI as a local portfolio beta" --body-file RELEASE_NOTES.md
gh pr checks feature/searchx-ai --watch
```

After the second reviewed merge, confirm the successful main run matches the displayed commit. Verify the frozen manifest from that commit in a fresh checkout. Stop if checks differ, the tag exists or any unrelated changes appear.

```bash
git fetch origin --tags
git log -1 origin/main
gh run list --branch main --limit 3
git switch --detach origin/main
sha256sum -c evaluation/phase63.freeze
git tag -a v2.0.0-beta.1 -m "SearchX AI experimental portfolio beta" HEAD
git push origin refs/tags/v2.0.0-beta.1
gh release create v2.0.0-beta.1 --verify-tag --prerelease --title "SearchX AI v2.0.0-beta.1" --notes-file RELEASE_NOTES.md
```
