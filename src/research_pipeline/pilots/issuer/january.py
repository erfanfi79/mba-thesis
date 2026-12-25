"""Generate the evidence presentation from real dated posts and archived SEC filings."""

import json
from datetime import timezone
from html import escape
from pathlib import Path

import duckdb
import pandas as pd

from ..apple.manual_review import redact
from ..presentation import chart, grid

JAN = Path("outputs/non_apple_rehearsal")
PRESS = "https://www.nasdaq.com/press-release/amc-raises-%24917-million-of-fresh-investment-capital-since-mid-december-of-2020-2021"


def january_sections(output=JAN):
    issuer = json.loads((output / "issuer.json").read_text())
    rank = pd.read_csv(output / "ranking.csv")
    filings = duckdb.read_parquet(issuer["filings"]).df().set_index("accession_number")
    review = pd.read_csv(output / "review_results.csv", dtype={"message_id": str})
    posts = duckdb.read_parquet(str(output / "selected_posts.parquet"))
    days = (
        posts.aggregate("day, count(*) as messages", "day")
        .order("day")
        .df()
        .set_index("day")
        .messages
    )
    baseline = next(
        row
        for row in issuer["exhibit_99_1"]
        if row["accession_number"] == "0001104659-20-134414"
    )
    if "future liquidation or bankruptcy" not in " ".join(
        baseline["exhibit_text"].split()
    ):
        raise ValueError(
            "Archived December exhibit does not support the baseline finding"
        )
    plot_days = days.reindex(pd.date_range("2021-01-02", "2021-01-30"))
    timeline = []
    examples = [
        (
            "268992564",
            "get wiped out by a bankruptcy and new shares be issued to the creditors",
            "0001104659-20-134414",
            "Commitment Letter",
            "بحث دربارهٔ ریسک بنیادیِ عمومی‌شده",
            "ریسک از دست رفتن سرمایهٔ سهام‌داران در ورشکستگی پیش‌تر در ضمیمهٔ 8-K دسامبر آمده بود.",
        ),
        (
            "276705091",
            "private equity (Silver Lake?) will come in",
            "0001104659-21-008352",
            "elected to convert",
            "تطبیق تأیید نشد",
            "حدس دربارهٔ تزریق سرمایه از سوی Silver Lake، تبدیل اوراق موجود به سهام را مشخص نمی‌کند.",
        ),
        (
            "277023085",
            "AMC Raises $917 Million of Fresh Investment Capital",
            "0001104659-21-006813",
            "approximately $917 million",
            "همان رویداد، پس از اطلاعیهٔ عمومی",
            "اطلاعیهٔ شرکت ساعت ۱۱:۳۵ UTC منتشر شد. پیام همان عنوان اطلاعیه را بازنشر کرد و ۴۲ ثانیه پیش از پذیرش 8-K ثبت شد. زمان اطلاعیه در منبع تا دقت دقیقه است.",
        ),
        (
            "279042063",
            "Silver Lake converts $600m in debt to 44m",
            "0001104659-21-008352",
            "elected to convert",
            "همان رویداد، پس از ثبت رسمی",
            "پیام تبدیل بدهی را به‌صراحت بیان کرد و ۱۱ دقیقه و ۳۲ ثانیه پس از پذیرش پرونده منتشر شد.",
        ),
    ]
    for key, evidence, accession, filing_term, label, note in examples:
        stamp, message = (
            posts.filter(f"message_id='{key}'")
            .project("created_at_utc,message_body")
            .fetchone()
        )
        filing = filings.loc[accession]
        if evidence not in message or filing_term not in filing.filing_text:
            raise ValueError(f"Evidence mismatch for {key}")
        stamp = stamp.astimezone(timezone.utc)
        accepted = pd.Timestamp(filing.accepted_datetime)
        timeline.append(
            {
                "message_id": key,
                "post_utc": stamp.isoformat(),
                "evidence": evidence,
                "accession": accession,
                "filing_utc": accepted.isoformat(),
                "lead_seconds": (
                    None
                    if label == "تطبیق تأیید نشد"
                    else int((accepted - stamp).total_seconds())
                ),
                "assessment": label,
                "note": note,
                "source": filing.source_url,
            }
        )
    events = pd.DataFrame(timeline)
    events["lead_seconds"] = events["lead_seconds"].astype("Int64")
    events.insert(
        4,
        "public_utc",
        [timeline[0]["filing_utc"], "", "2021-01-25T11:35:00+00:00", ""],
    )
    cases = []
    for row in events.itertuples():
        cases.append(
            f'<h3>{row.assessment}</h3><div lang="en" dir="ltr"><q>{escape(row.evidence)}</q></div>'
            f"<p>پیام <bdi>{row.post_utc}</bdi> · پذیرش پرونده <bdi>{row.filing_utc}</bdi>.</p><p>{row.note} "
            f'<a href="{escape(row.source)}">اصل پروندهٔ SEC</a></p>'
        )
    reviews = review.assign(message_body=review.message_body.map(redact))
    prefix = "بازهٔ نمونه ۲ تا ۳۰ ژانویهٔ ۲۰۲۱ به وقت UTC · تحلیل مستقیم دستیار"
    summary = (
        "<p><strong>این اجرا از ۹ فایل موجود به حجم ۱٫۸۰ گیگابایت استفاده می‌کند.</strong> فایل‌های جدید فوریه تا مارس موضوع اجرای جداگانه‌اند."
        " نمونهٔ ژانویه ۱۹ روز دارای مشاهده داشت. روزهای بدون مشاهده پوشش نامعلوم دارند.</p>"
        "<p>در رتبه‌بندی همهٔ نمادهای مشاهده‌شده با حذف اپل، AMC با <strong>۴۲۸٬۱۴۲</strong> پیام و GME با ۲۷۸٬۳۳۳ پیام دو رتبهٔ اول بودند."
        " معیار، متن غیرخالی و زمان دقیق برای هر شناسهٔ یکتا بود. نماد AMC روی جلد پروندهٔ همان دوره تأیید شد."
        " جدول زیر نمادهای مشاهده‌شده را پیش از بررسی نوع ابزار نشان می‌دهد.</p>"
        + grid(rank.head(10))
    )
    coverage = (
        chart(
            plot_days.rename(index=lambda day: day.strftime("%d")),
            "AMC | Observed posts by UTC date, January 2021",
        )
        + f"<p>{int(days[days.index.day >= 27].sum()):,} پیام در ۲۷ تا ۳۰ ژانویه ثبت شد. تمرکز زمانی نمونه بر نتیجهٔ غربال اثر دارد.</p>"
    )
    review_table = (
        "<p>۲۰ نامزد کلیدواژه‌ای و ۲۰ پیام با انتخاب تصادفی از سایر پیام‌ها، بر اساس خود متن خوانده شدند."
        " در این نمونه صفر پیام ریسک بنیادی مشخصی برای AMC داشت. ۷ پیام مبهم و ۳۳ پیام فاقد ریسک بنیادیِ مشخص شرکت بودند."
        " نتیجه به همین نمونه مربوط است. مثال رایج خطا تشخیص واژهٔ شکایت در پیامی دربارهٔ کارگزاری بود.</p>"
        + grid(pd.crosstab(reviews.stratum, reviews.status).reset_index())
        + grid(
            reviews[
                [
                    "sample_id",
                    "created_at_utc",
                    "stratum",
                    "message_body",
                    "status",
                    "note_fa",
                ]
            ]
        )
    )
    documents = (
        f"<p>{len(filings)} پروندهٔ SEC بین ژانویهٔ ۲۰۲۰ و ۲ مارس ۲۰۲۱ دریافت شد. موارد زیر نتیجهٔ بررسی هدفمند خارج از نمونهٔ ۴۰تایی هستند."
        " پذیرش پرونده با نزدیک‌ترین رویداد مرتبط مقایسه شده است. این خط زمانی از منابع عمومیِ قابل شناسایی استفاده می‌کند.</p>"
        + "".join(cases)
        + f'<p><a href="{PRESS}">اطلاعیهٔ رسمی تأمین مالی AMC با زمان انتشار</a> · '
        '<a href="https://investor.amctheatres.com/sec-filings/all-sec-filings/content/0001104659-20-134414/tm2036414d7_ex99-1.htm">ضمیمهٔ نقدینگی دسامبر</a></p>'
    )
    verdict = (
        "<p>تعداد زیاد پیام به تنهایی ریسک بنیادی یا هشدار زودتر از اطلاعات عمومی تولید نکرد."
        " بررسی هدفمند نشان داد میان حجم بحث، موضوع ریسک و تازگی خبر تفاوت عملی وجود دارد."
        " برای دفاع از روش پژوهش، مورد تأمین مالی نمونهٔ قابل اندازه‌گیری است. تقدم ۴۲ ثانیه‌ای نسبت به ثبت SEC در همان دقیقهٔ انتشار اطلاعیهٔ عمومی رخ داد."
        " در هیچ‌یک از موارد بازبینی‌شده تقدم بر خبر عمومی تأیید نشد.</p>"
    )
    return (
        prefix,
        [
            ("انتخاب شرکت بر اساس داده", summary),
            ("پوشش روزانه", coverage),
            ("خوانش ۴۰ پیام", review_table),
            ("تطبیق هدفمند با SEC", documents),
            ("نتیجهٔ آزمون", verdict),
        ],
        events,
    )
