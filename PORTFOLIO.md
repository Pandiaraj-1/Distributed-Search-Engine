# SearchX AI

A distributed search engine with an independent keyword path and an experimental cited-answer service. The project explores how to keep search available when generation fails and how to measure the gap between accurate citations and accurate answers.

- Built a Kafka and PostgreSQL crawl pipeline with atomic page and link persistence and tested redelivery after a simulated Redis failure.
- Implemented deterministic pagination over a bounded 10,000-hit Elasticsearch window with PageRank and URL deduplication.
- Integrated local FastEmbed retrieval, Qdrant, LangChain and four permission-scoped MCP tools with explicit LangGraph routing.
- Evaluated local Gemma 3 4B on 20 frozen public and synthetic cases. Strict matches improved from 5 to 7 of 12 answerable cases while input tokens fell 56%. Labels are provisional and public results were 2/6.
- Tested dependency failures, recovery and browser behavior using disposable Docker services and Playwright.

[Demonstration](DEMO.md) · [Evidence](RAG_DIAGNOSIS.md) · [Limitations](KNOWN_LIMITATIONS.md)
