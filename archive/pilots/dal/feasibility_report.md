# StockTwits feasibility and observed sample quality

**First milestone, December 9, 2026.** Anonymous S3 listing and sample reads succeeded. The prefix `s3://stocktwits-nyu/dataset/v1/data/csv/` contained **749 CSV files** totaling **122,521,524,017 bytes** (114.11 GiB). The project volume had about **54.2 GiB** free at the time. Downloading the full raw archive alone would require about **59.9 GiB** of additional space. Processed copies, indexes, and temporary files would require further space that this audit did not measure. [Object inventory](stocktwits_audit/stocktwits_s3_inventory.csv)

## Inventory and sample scope

| Observed directory | CSV files | Raw size (GiB) | Complete rows inspected |
|---|---:|---:|---:|
| feature_wo_messages | 248 | 28.71 | 3,586 |
| messages | 205 | 51.19 | 1,952 |
| msg_info | 66 | 13.07 | 4,604 |
| sentiments | 61 | 6.14 | 4,908 |
| symbol_sentiments | 34 | 4.25 | 4,587 |
| symbols | 135 | 10.75 | 4,422 |
| **Total** | **749** | **114.11** | **24,059** |

The audit chose the first, middle, and last filename in each sorted group. It requested bytes 0 through 65,535 using the corresponding object ETag. The 18 raw fragments totaled **1,179,648 bytes** (1.125 MiB), and each retained the exact S3 response bytes. The manifest records object versions and byte ranges. Processed copies contain complete CSV records only. The row total spans related tables, so the number and distribution of unique platform posts cannot be inferred from it. [Manifest](../../../data/manifests/stocktwits_downloads.json) · [Machine-readable report](stocktwits_audit/stocktwits_feasibility_report.json)

## Observed quality and structure

- The column names and order in all 18 fragments matched the documented schema for their tables. The directory is named **msg_info**. All 24,059 inspected rows had a message ID. All 1,952 sampled `messages` records had text. Within each fragment, message IDs were unique and every complete record had the expected field count. [Quality by fragment](stocktwits_audit/stocktwits_sample_quality.csv)
- Of 3,586 `feature_wo_messages` rows, 2,798 lacked a sentiment value, 671 were labeled Bullish, and 117 were labeled Bearish. The `sentiments` sample included `1.0` and `-1.0`. Source values were preserved. Missing sentiment should remain unlabeled in downstream work. [Quality report](stocktwits_audit/stocktwits_feasibility_report.html)
- The `feature_wo_messages` sample included second-resolution UTC timestamps. The samples from `symbols`, `sentiments`, and `symbol_sentiments` used calendar dates in `created_at`. Examples across tables were `2008-05-27T15:28:28Z` and `2008-05-27`. Intraday joins require the original time precision. The JSON report records monthly distributions and each fragment's date bounds. [Time detail](stocktwits_audit/stocktwits_feasibility_report.json)
- Of 4,422 sampled `symbols` rows, 690 contained multiple entries in `symbol_list`. In some cases, `symbol` displayed only one of them. Four distinct IDs in this sample mentioned DAL, and one had text in the independent `messages` sample. Of 3,586 IDs sampled from `feature_wo_messages`, 776 also appeared in the `messages` sample. The unmatched IDs describe the sampled byte ranges. [Evidence by file](stocktwits_audit/stocktwits_feasibility_report.json)

## Post characteristics in the samples

The six directories contain related tables. A post may be a reply, mention several companies, and carry a bullish label at the same time. The counts below are overlapping characteristics measured from the processed samples. [Sample report and file paths](stocktwits_audit/stocktwits_feasibility_report.json)

| Characteristic | Historical sample observation |
|---|---|
| Text and links | All 1,952 `messages` rows contained `message_body`. In 346 bodies, at least one address began with `http://` or `https://`. The linked destinations were outside the review. |
| Replies and conversations | Of 3,586 `feature_wo_messages` rows, 954 contained a reply-to ID and 307 others contained only a parent ID. Both fields were blank in 2,325 rows. Blank fields alone leave the post's relationship to a conversation uncertain. |
| Company mentions | In the same 3,586 rows, 1,066 messages had an empty symbol list, 2,124 had one symbol, and 396 had multiple symbols. Counts refer to entries in `symbol_list`. |
| Author-declared sentiment | The same sample had 671 bullish, 117 bearish, and 2,798 unlabeled posts. Text tone would require a separate assessment. |
| Images, video, and audio | All 749 files at the audited prefix were CSV. The inspected headers contained no dedicated multimedia attachment field. The audit found no evidence of playable audio messages. Text links may point to media outside the archive. |

The documented direct API `Message` object can carry text, conversation metadata, reshares, links, chart images, or video URLs. These fields can identify referenced media. The documentation reviewed here gave no guarantee of standalone audio messages or audio files. Count message creation events when measuring new posts. Likes, follows, and deletions can also appear in the event stream and have distinct meanings. [Official Firestream message and event formats](https://firestream.stocktwits.com/documentation/stream)

## Acquiring posts from 2023 onward

| Research need | Acquisition route | Scope and format |
|---|---|---|
| Analyze the academic archive | Read the public S3 `v1` files without a StockTwits account | The authors describe 2008–2022 coverage. Text and metadata are separate CSVs joined by `message_id`. This version's coverage from 2023 onward was unverified. [Dataset documentation](https://github.com/Jaxingjili/StockTwits-from-2008-to-2022) |
| Recover historical posts from January 2023 | Request dated Firestream message backups using an authorized account | Requests target specific dates. Backups are gzip-compressed JSON Lines. File availability and entitlement require verification. [Backup documentation](https://firestream.stocktwits.com/documentation/backups) |
| Collect posts from the time of connection | Use an authorized Firestream `GET /stream` connection | Events arrive live. The latest `seq_id` can be used to attempt resumption within the preceding 24 hours. Investigate older gaps with dated backups. [Live stream documentation](https://firestream.stocktwits.com/documentation/stream) |

### Proposed thesis acquisition workflow

1. **Request access to post text.** The StockTwits subscription page directed research API inquiries through **Enterprise → Get in Touch**. For the DAL pilot, request relevant public post text from January 1, 2023 through the study end date, including replies, publication time, all associated symbols, and user sentiment labels. Ask for a sample day, available dates, ticker filters, request limits, academic pricing, and thesis retention and quotation terms. The documentation reviewed at the time described up to one year of sentiment *metrics* for Edge and said new developer app registration was paused. [Enterprise inquiry](https://stocktwits.com/subscriptions) · [Plan comparison](https://help.stocktwits.com/c/stocktwits-edge/stocktwits-edge/plans-compared) · [Developer registration](https://api.stocktwits.com/developers)
2. **Test one day after access is granted.** Firestream uses HTTPS and HTTP Basic authentication for entitled accounts. Select a 2023 message backup in the account dashboard. The documented route is `GET /backups/{file_type}/{year}/{month}/{day}`. A successful request redirects to a temporary download URL. A 401 indicates an authentication issue, and a 404 indicates the requested file was not found. Treat an unavailable day as unknown coverage. [Firestream authentication](https://firestream.stocktwits.com/) · [Backup responses](https://firestream.stocktwits.com/documentation/backups)
3. **Measure DAL coverage on that sample.** Preserve the compressed file in the raw layer and record its date, size, and SHA-256. In the processed copy, verify body, ID, and timestamp and search all entries in `symbols` for DAL. Report unique posts, missing bodies, and dates without files separately. After verifying the sample and estimating size, repeat for the agreed interval. The official CSV conversion tool includes `--keep` to retain the original backup. [Backup conversion tool](https://firestream.stocktwits.com/documentation/flatten-script)

**Status on December 9, 2026.** The project tested S3 downloads against actual data. Firestream details came from official documentation. Authenticated acquisition of posts from 2023 onward had not been performed. The earliest date available to the research account, day-by-day coverage, pricing, and limits still needed confirmation from StockTwits. Record the last observed S3 date and the first API retrieval date, together with any gap or overlap, before combining sources.

## Implications for single-issuer extraction

The sampled beginning of `msg_102.csv` had IDs from 354434000 to 354434560. The beginning of `msg_204.csv` had IDs from 9707000 to 9707702. Both fragments were ascending internally, yet the higher file number did not correspond to higher message IDs. The audit did not measure full-file minima and maxima. Reliable extraction for the second milestone therefore required checking all associated symbols and either streaming source data or building a verified ID index. Filename numbers alone gave insufficient evidence to exclude files. [Measured ranges](stocktwits_audit/stocktwits_sample_quality.csv)

## Sources and access limits

- The dataset authors report 2008–2022 coverage, more than 550 million posts, and 7 million users. These are author-reported figures. The sizes and object counts above came from the live S3 audit. [Authors' repository](https://github.com/Jaxingjili/StockTwits-from-2008-to-2022) · [Access guide](https://github.com/Jaxingjili/StockTwits-from-2008-to-2022/blob/main/dataset_access.md)
- The public SEC submissions JSON for Delta Air Lines, CIK 0000027904, was accessible on the web that day. It included 10-K, 10-Q, and 8-K records. The local client test with a research User-Agent and the retrieval of original filings belonged to the second milestone. [Official SEC submissions](https://data.sec.gov/submissions/CIK0000027904.json)
- A local Yahoo Finance request for DAL daily data for December 26–30, 2022 returned **HTTP 429 Too Many Requests**. This request yielded no market prices on that connection. [Historical DAL request](https://query1.finance.yahoo.com/v8/finance/chart/DAL?period1=1672012800&period2=1672444800&interval=1d)

## Delivery verification

The Python package and command-line entry point ran successfully. Both `audit` and `sample` succeeded against public S3. A rerun reused the 18 fragments from the same manifest. All 19 tests passed, including live S3 and the saved-sample regression. The regression checked each fragment's size and SHA-256 against the manifest and an independent S3 read and compared the processed CSV to the complete records in each fragment. [Test instructions](../../../README.md)
