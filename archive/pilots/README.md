# Historical pilot archive

The DAL and AAPL notebooks and pilot reports are prior research records. Use the notebooks in the main project for new studies.

The full repository includes the [DAL assessment](dal/final_research_assessment.html), [archive audit](dal/feasibility_report.md), [retrieval and storage milestone](dal/milestone2.md), and [single-company notebook milestone](dal/milestone3.md). The [AAPL feasibility summary](aapl/results/reports/research_feasibility_summary.md) records the targeted extraction and evidence review.

The original source tree and configuration are preserved in Git revision `2354ef6`. The AAPL project and SEC ZIPs remain under `aapl/results/` when available locally. The previous DAL project ZIP remains in `dist/`. Raw source files and provider generations retain their paths under `data/`. These caches may be absent from a separate checkout.

The local AAPL snapshot pin records the two verified StockTwits generations and their date bounds. The SEC generation in that pin ends in December 2022 and has limited baseline coverage. The separate VirnetX reviewed case joins the original message and Apple filing to the earlier counterparty announcement. Neither the pin nor the old notebook is needed for routine runs.

Use the historic source bundle with the historic notebooks if you need to repeat the original experiment. For a read-only replay in the new notebook, select cached mode and use `archive/pilots/aapl/cache_pins.json` with the archived issuer and the January 2021 reporting dates. This exercises the generic workflow and keeps the original releases intact.

The optional local review in `aapl/local_review/` replays the prior VirnetX evidence check and stays outside version control and shared ZIPs. Its reviewer field describes the earlier pilot evidence review. It does not assert independent adjudication or full review of the filing.
