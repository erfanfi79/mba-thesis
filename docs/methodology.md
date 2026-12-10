# Methods and evidence review

## Research unit and time

The target in question one is a new corporate risk disclosure or a material update in a covered SEC filing. A row is an issuer–day observation anchored at midnight in the configured timezone, America/New_York by default. Exact post times and SEC acceptance times are normalized to UTC. The feature window is the seven local calendar days ending before midnight. The forecast horizon is the 30 local calendar days starting at that midnight. Prior reports are checked against the configured historical filing baseline, 365 calendar days by default.

The panel holds counts of observed posts, messages with text, candidate mentions and prior SEC reports. The complete-coverage social counts are null outside verified coverage. Observed counts in a partial interval are lower bounds. The optional news count uses timestamps before the cutoff and remains an observed count. News must be sampled independently of later event labels. Risk category matches are keyword candidates. Market bars can be collected separately for exploratory alignment.

Filing windows in the notebook are descriptive checks anchored on acceptance, including post-acceptance windows. Their contents are separate from the forecast features.

## Review files

Copy the generated templates to a private review directory as `events.csv` and `links.csv`.

- In `events.csv`, set `assessment` to `new`, `material_update`, `repeated`, `no_material_event`, `unresolved` or `pending`. Use the same event ID for the same disclosure across multiple forms. Assign a different ID to a materially different update. A material or repeated event needs the category, description, reviewer identifier, and an exact excerpt from the archived filing. Mark `filing_review_complete` true only after reviewing the whole filing for in-scope exposures. Keep a pending row for any unresolved scope within a filing. Record factual checks on the baseline and precise evidence in the description or local review notes.
- In `links.csv`, use `same_event`, `different_event`, `uncertain` or `pending` for the event match. Confirmed matches require an exact excerpt of the original message. A lead before the company's filing may reflect a reaction to an earlier public disclosure. Enter the earliest verified publication timestamp, URL, and evidence in the event table when available.
- A positive label requires a confirmed event and enough archived filings to evaluate novelty over the stated baseline. A zero requires verified SEC coverage and complete filing review within the horizon. An unreviewed filing, uncertain filing time or inadequate coverage leaves unresolved labels blank. Each event contributes at most once to the same issuer–day.

Do not evaluate prediction accuracy on keyword hits or on the demonstration fixtures. A later model phase should preserve temporal splits and test any incremental value against the independent public-information baseline.
