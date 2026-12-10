# Milestone 3. Single-company notebook

The [historical notebook](01_single_company_data_pipeline.ipynb) retrieves data, records provenance, checks quality, combines daily observations, and exports a supervisor review copy for one ticker. The historical source bundle contains its installation guide. The [current installation guide](../../../docs/installation.md) covers the maintained workflow.

| Run on December 9, 2026 | Stocktwits | SEC | Market |
|---|---|---|---|
| Real DAL, cached files, 2008 through the end of 2022 | 9 relevant IDs, 1 available body, and 38 message–symbol pairs in the sample | Four filings from February to April 2022, including one 10-K, one 10-Q, and two 8-Ks | The configured DAL provider returned HTTP 429. The market observation count is null in the summary table. |
| Synthetic DAL, February 10 through April 15, 2022 | 4 messages and 3 bodies, including a multi-symbol message and a record without a body | Three fabricated filings, one of each form | Three fabricated daily prices with trading volume and incomplete adjusted-price data |

The real sample had no daily overlap between selected messages and retrieved filing dates. It cannot establish whether a post preceded a risk disclosure or whether the posts were related to returns. The synthetic example tests a day with two filings and two messages, confirming that the daily join preserves both counts without multiplying rows. The IBM prices came from a separate run.

- [Real DAL quality report](milestone3/cached/integration_quality.html) · [Machine-readable report and source provenance](milestone3/cached/integration_quality.json) · [Real coverage chart](supervisor_review/delivery/cached/observed_coverage.png)
- [Synthetic quality report](milestone3/fixture/integration_quality.html) · [Synthetic text sample](supervisor_review/delivery/fixture/sample_messages.csv) · [Synthetic charts](supervisor_review/delivery/fixture/observed_coverage.png)

The shareable copy is in `outputs/supervisor_review/delivery/`. The real post sample is available only in the local `cached` output. The ZIP package includes synthetic text samples, public filing metadata, quality reports, and charts from real and synthetic runs. Private contact details, raw research data, and the virtual environment are excluded.

Both offline modes ran from the first cell to the last. Tests cover day boundaries after time zone conversion, message and filing counts in daily joins, returns with missing prices, protection of user IDs, and the distinction between an unavailable source and a source with no matching observations. A separate live run for February 11, 2022 read six 16 KiB S3 ranges. Those ranges contained no matching DAL messages for the selected date. The run retrieved one real 10-K and recorded the market HTTP 429 error. [Live smoke test report](milestone3/live/integration_quality.json)

The network-enabled suite passed all 36 tests. To verify the original delivery, the team extracted the ZIP into a fresh directory, installed its Python package, and ran the synthetic notebook in a new kernel. The offline test suite in the extracted package passed 31 tests and skipped five that required network access or local data. Rebuilding the original ZIP from that directory reproduced its SHA-256.
