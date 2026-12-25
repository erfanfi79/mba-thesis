"""Validate filing assessments and link reviewed events to original messages."""

import pandas as pd

from .inputs import utc_stamp

EVENT_FIELDS = [
    "ticker",
    "accession_number",
    "event_id",
    "assessment",
    "risk_category",
    "event_description",
    "filing_evidence",
    "filing_review_complete",
    "reviewer",
    "first_public_at_utc",
    "first_public_url",
    "first_public_evidence",
]


LINK_FIELDS = [
    "ticker",
    "event_id",
    "message_id",
    "assessment",
    "message_evidence",
    "reviewer",
]


MATERIAL = {"new", "material_update"}


def review_events(filings, events):
    filed = filings.set_index(["ticker", "accession_number"])
    records, reviewed = [], set()
    for row in events.itertuples(index=False):
        key = (row.ticker, row.accession_number)
        if key not in filed.index:
            raise ValueError(
                f"Review refers to a filing outside pinned study data: {key}"
            )
        if row.assessment not in MATERIAL | {
            "pending",
            "repeated",
            "no_material_event",
            "unresolved",
        }:
            raise ValueError(f"Unknown filing assessment: {row.assessment}")
        complete = row.filing_review_complete.strip().lower()
        if complete not in {"", "true", "false"}:
            raise ValueError("filing_review_complete must be true or false")
        if complete == "true":
            if not row.reviewer or row.assessment in {"pending", "unresolved"}:
                raise ValueError(
                    "Completed filing reviews require a reviewer and resolved assessment"
                )
            reviewed.add(key)
        if row.assessment not in MATERIAL | {"repeated"}:
            continue
        if (
            not all(
                (
                    row.event_id,
                    row.risk_category,
                    row.event_description,
                    row.filing_evidence,
                    row.reviewer,
                )
            )
            or row.filing_evidence not in filed.loc[key, "filing_text"]
        ):
            raise ValueError(
                "Event reviews require an ID, category, reviewer and exact filing evidence"
            )
        accepted = filed.loc[key, "filing_acceptance_timestamp"]
        if pd.isna(accepted):
            raise ValueError(f"Event filing lacks an exact acceptance timestamp: {key}")
        earlier = pd.NaT
        if row.first_public_at_utc:
            earlier = utc_stamp(row.first_public_at_utc)
            if earlier > accepted or not (
                row.first_public_url.startswith(("https://", "http://"))
                and row.first_public_evidence
            ):
                raise ValueError(
                    "First public time requires a URL and evidence no later than acceptance"
                )
        elif row.first_public_url or row.first_public_evidence:
            raise ValueError("Public evidence requires an exact first public timestamp")
        records.append(
            {
                **row._asdict(),
                "filing_acceptance_timestamp": accepted,
                "first_public_at_utc": earlier,
            }
        )
    unresolved = events.loc[
        events.assessment.isin(["pending", "unresolved"]),
        ["ticker", "accession_number"],
    ]
    reviewed.difference_update(unresolved.itertuples(index=False, name=None))
    columns = EVENT_FIELDS + ["filing_acceptance_timestamp"]
    frame = pd.DataFrame(records, columns=columns)
    if frame.empty:
        return frame, reviewed
    ordered = frame.sort_values("filing_acceptance_timestamp")
    result = []
    for _, group in ordered.groupby(["ticker", "event_id"], sort=False):
        first = group.iloc[0].copy()
        public = group.loc[group.first_public_at_utc.notna()].sort_values(
            "first_public_at_utc"
        )
        if not public.empty:
            for field in (
                "first_public_at_utc",
                "first_public_url",
                "first_public_evidence",
            ):
                first[field] = public.iloc[0][field]
        result.append(first)
    return pd.DataFrame(result, columns=columns), reviewed


def link_evidence(posts, events, links):
    post_lookup = posts.set_index(["ticker", "message_id"])
    lookup = events.set_index(["ticker", "event_id"])
    rows = []
    if links.duplicated(["ticker", "event_id", "message_id"]).any():
        raise ValueError("Each message–event combination needs a single review")
    for row in links.itertuples(index=False):
        if row.assessment not in {
            "pending",
            "same_event",
            "different_event",
            "uncertain",
        }:
            raise ValueError(f"Unknown link assessment: {row.assessment}")
        key, post_key = (row.ticker, row.event_id), (row.ticker, row.message_id)
        if key not in lookup.index or post_key not in post_lookup.index:
            raise ValueError(
                "A link must refer to an event and an original message in the same issuer"
            )
        event, post = lookup.loc[key], post_lookup.loc[post_key]
        posted, accepted = post.created_at_utc, event.filing_acceptance_timestamp
        public = event.first_public_at_utc
        relation = row.assessment
        lead = None
        if row.assessment != "pending" and not row.reviewer:
            raise ValueError("Reviewed message links require reviewer attribution")
        if row.assessment == "same_event":
            if (
                not row.message_evidence
                or not isinstance(post.message_body, str)
                or row.message_evidence not in post.message_body
            ):
                raise ValueError("Same-event links require exact message evidence")
            if pd.isna(posted):
                relation = "message_time_unknown"
            else:
                lead = (accepted - posted).total_seconds() / 86400
                if posted >= accepted:
                    relation = "at_or_after_filing"
                elif pd.isna(public):
                    relation = "pre_filing_public_time_unknown"
                elif posted < public:
                    relation = "pre_public_candidate"
                else:
                    relation = "public_reaction_before_filing"
        rows.append(
            {
                **row._asdict(),
                "message_at_utc": posted,
                "filing_accepted_at_utc": accepted,
                "first_public_at_utc": public,
                "lead_days": lead,
                "timing_class": relation,
            }
        )
    return pd.DataFrame(
        rows,
        columns=LINK_FIELDS
        + [
            "message_at_utc",
            "filing_accepted_at_utc",
            "first_public_at_utc",
            "lead_days",
            "timing_class",
        ],
    )
