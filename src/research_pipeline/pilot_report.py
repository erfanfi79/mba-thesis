"""Portable Persian presentation of the saved pilot, with no inference calls."""

import base64
import io
import json
from html import escape

import pandas as pd
from matplotlib.figure import Figure

from .pilot import OUT, table
from .pilot_evidence import screened

TITLES = {
    4: "پوشش زمانی و محتوای پیام‌های اپل",
    5: "تفکیک ریسک بنیادی از نظر معاملاتی",
    6: "بررسی متن گزارش‌ها و تغییرات عوامل ریسک",
    7: "تطبیق ادعای سرمایه‌گذار با رویداد و خبر عمومی",
    8: "آیا پیام‌ها می‌توانند هشدار زودهنگام بدهند؟",
}


def grid(frame):
    return (
        '<div class="scroll">'
        + frame.to_html(index=False, border=0, escape=True)
        + "</div>"
    )


def chart(series, title):
    fig = Figure(figsize=(8, 2.9), layout="constrained")
    ax = fig.subplots()
    bars = ax.bar(series.index.astype(str), series.fillna(0), color="#16766c")
    ax.bar_label(
        bars, labels=[f"{v:,.0f}" if pd.notna(v) else "" for v in series], fontsize=7
    )
    ax.set_title(title, loc="left", fontsize=11)
    ax.spines[["top", "right"]].set_visible(False)
    ax.set_ylim(0, series.max() * 1.23)
    ax.tick_params(axis="x", labelsize=8, rotation=35)
    buffer = io.BytesIO()
    fig.savefig(buffer, format="png", dpi=135)
    return f'<img width="800" style="max-width:100%" alt="{escape(title)}" src="data:image/png;base64,{base64.b64encode(buffer.getvalue()).decode()}">'


def demo():
    source = json.loads((OUT / "upload/demo.json").read_text())["posts"]
    replies = json.loads((OUT / "example.json").read_text())
    frame = pd.DataFrame(replies).merge(pd.DataFrame(source), on="id", validate="1:1")
    frame["message_id"] = frame.id.map(
        json.loads((OUT / "private_map.json").read_text())
    )
    return frame.merge(
        screened()[["message_id", "label"]], on="message_id", validate="1:1"
    )


def coverage():
    posts = table("messages")
    daily = table("daily_features")
    days = daily[daily.date < "2021-02-01"].set_index("date").observed_message_count
    days.index = days.index.strftime("%d")
    groups = posts.groupby("experiment").agg(
        messages=("message_id", "nunique"), texts=("message_body", "count")
    )
    return [
        f"<p>از دو بازهٔ ۲ تا ۷ و ۲۰ تا ۳۰ ژانویهٔ ۲۰۲۱ به وقت UTC، تعداد <b>{posts.message_id.nunique():,}</b> پیام یکتای دارای متن و زمان دقیق بازیابی شد. جدول بر اساس دو نوبت استخراج است.</p>"
        + grid(groups.reset_index()),
        chart(days, "AAPL | Observed posts by New York date, January 2021")
        + "<p>در نمودار، روزهای بدون ستون پوشش نامعلوم دارند. روزهای مرزی ممکن است ناقص باشند. در کل ۷۳۰ روز سال‌های ۲۰۲۱ و ۲۰۲۲، فقط ۱۵ روز نیویورک در محدودهٔ بررسی‌شده پوشش کامل داشتند، ۴ روز ناقص و ۷۱۱ روز نامعلوم بودند.</p>",
        chart(
            posts.sentiment_label.value_counts(),
            "Author sentiment tags | selected intervals",
        )
        + "<p>برچسب احساسات دیدگاه نویسنده را نشان می‌دهد. حتی یک نویسندهٔ خوش‌بین به سهام طرف مقابل می‌تواند از زیان اپل خبر دهد.</p>",
    ]


def analysis():
    frame = screened()
    data = demo()
    state = json.loads((OUT / "screen.json").read_text())
    batches = state["batches"]
    counts = pd.crosstab(frame.label, frame.keyword).rename(
        columns={True: "کلیدواژه", False: "تصادفی"}
    )
    return [
        f"<p>در نمونهٔ ۵۰۰تایی، ۲۰۳ پیام با کلیدواژه و ۲۹۷ پیام تصادفی از بقیه انتخاب شد. مدل محلی <bdi>{escape(state['model'])}</bdi> صد پیام نخست را در {sum(b['seconds'] for b in batches[:10]):.0f} ثانیه و کل نمونه را در {sum(b['seconds'] for b in batches):.0f} ثانیه پردازش کرد. بیشترین حجم ثبت‌شده برای مدل بارگذاری‌شده {max(b['loaded_bytes'] or 0 for b in batches) / 2**30:.2f} گیبی‌بایت بود. زمان شامل بارگذاری و انتظار پردازش است. برچسب‌های زیر پیشنهاد مدل‌اند.</p>"
        + grid(counts.reset_index()),
        "<h3>بازخوانی هدفمند ۲۰ پیام توسط دستیار</h3><p>۵ مورد مواجهه با ریسک، ۳ مورد مبهم و ۱۲ مورد فاقد شاهد کافی برای ریسک اختصاصی اپل بودند. این نمونه برای توضیح خطاست و داوری مستقل انسانی ندارد. سه پیام به احتمال شکایت فیسبوک اشاره می‌کنند. در دسته‌بندی اولیه، مدل محلی حکم خسارت را رقابت و خبر مثبت تأمین‌کننده را عرضه شمرده است.</p>"
        + grid(
            data[["text", "label", "status", "category", "note_fa"]].rename(
                columns={
                    "text": "متن با حذف نشانی‌ها",
                    "label": "مدل محلی",
                    "status": "بازخوانی",
                    "category": "دسته",
                    "note_fa": "دلیل",
                }
            )
        ),
        "<h3>شاهدهای متنی</h3><p>در ستون پیامد، unknown یعنی پیام جزئیات بیشتری نمی‌دهد. گزارش ادعای یک شخص به معنای تأیید آن ادعا نیست.</p>"
        + grid(
            data.query("status=='exposure'")[
                ["id", "evidence", "cause", "effect", "certainty"]
            ]
        ),
    ]


def filings():
    files = table("sec_filings")
    sections = table("sec_filing_sections")
    risks = (
        sections[sections.item == "1A"]
        .merge(files, on="accession_number")
        .sort_values("accepted_datetime")
    )
    risks["characters"] = risks.section_text.str.len()
    risks["explicit_no_change"] = risks.section_text.str.contains(
        "no material changes", case=False
    )
    anchor = risks[risks.accession_number == "0000320193-21-000010"].iloc[0]
    prior = risks[risks.accepted_datetime < anchor.accepted_datetime].iloc[-1]
    return [
        "<p>۲۵ سند در دوره و ۶ سند پیشینه در دسترس است. برای بررسی تازگی یک ریسک باید متن کامل و ضمیمه‌های مرتبط را با اسناد پیشین مقایسه کرد.</p>"
        + grid(
            files.groupby(["in_research_period", "filing_type"])
            .size()
            .reset_index(name="documents")
        ),
        "<p>ستون آخر وجود عبارت صریح «بدون تغییر بااهمیت» را در بخش ۱A بررسی می‌کند. طول متن یا نبود این عبارت، تازگی ریسک را ثابت نمی‌کند.</p>"
        + grid(
            risks[["filing_date", "filing_type", "characters", "explicit_no_change"]]
        ),
        f"<h3>گزارش سالانه و فصل بعد</h3><blockquote dir='ltr'>{escape(prior.section_text[:330])}…</blockquote><blockquote dir='ltr'>…{escape(anchor.section_text[-160:])}</blockquote><p>گزارش فصلی به گزارش سالانهٔ ۲۰۲۰ ارجاع می‌دهد. جزئیات پروندهٔ حقوقی در جای دیگری از همین سند آمده است. تعیین تازگی آن نیازمند بررسی سابقهٔ پرونده است.</p>",
    ]


def matching():
    data = json.loads((OUT / "evidence.json").read_text())
    cases = table("candidate_event_matches")
    anchor = cases[cases.message_id == "276849455"].iloc[0]
    lead = (
        pd.Timestamp(anchor.filing_acceptance_timestamp)
        - pd.Timestamp(anchor.message_timestamp)
    ).total_seconds() / 86400
    pairs = pd.DataFrame(data["pairs"])
    pairs["score"] = pairs.score.round(3)
    pairs["post"] = pairs.message_id.map(cases.set_index("message_id").message_evidence)
    return [
        f"""<h3>پروندهٔ VirnetX و اپل</h3><p>پیام از حکم حدود ۵۰۰ میلیون دلار و حق امتیاز سخن می‌گوید. در گزارش اپل مبلغ گرد‌شدهٔ ۵۰۳ میلیون دلار آمده است.</p>
        <blockquote dir="ltr">{escape(anchor.message_evidence)}</blockquote><blockquote dir="ltr">{escape(data["documents"][anchor.filing_accession_number])}</blockquote>
        <ol><li>۲ نوامبر ۲۰۲۰ · اعلام عمومی رأی هیئت‌منصفه</li><li>۱۵ ژانویهٔ ۲۰۲۱ · اعلام حکم نهایی و حق امتیاز</li><li>۲۴ ژانویه، ساعت ۱۷:۴۴ UTC · پیام سرمایه‌گذار</li><li>۲۷ ژانویه، ساعت ۲۳:۰۳ UTC · پذیرش گزارش فصلی اپل</li></ol>
        <p>پیام <b>{lead:.2f} روز</b> پیش از پذیرش گزارش و حدود ۹ روز پس از انتشار خبر حکم نهایی بود. این نمونه واکنش به خبر عمومی است. <a href="https://ir.virnetx.com/news-releases/news-release-details/virnetx-receives-5028-million-plus-interest-supplemental-damages/">اطلاعیهٔ طرف دعوا</a> · <a href="{escape(anchor.filing_source_url)}">گزارش اپل</a></p>""",
        f"<h3>آزمون بازیابی معنایی و داوری مدل</h3><p>برای سه پیام منتخب، مدل Nomic تعداد {len(data['documents'])} قطعهٔ از پیش انتخاب‌شده از پرونده‌ها و ضمیمه‌ها را به ترتیب شباهت مرتب کرد. مدل Qwen نخستین نتیجه و جفت از پیش بررسی‌شده را خواند. ستون رتبه جایگاه متن و امتیاز، شباهت کسینوسی است. این آزمون به اسناد پس از پیام دسترسی دارد و فقط برای تطبیق گذشته‌نگر است.</p>"
        + grid(pairs[["post", "accession", "rank", "score", "match", "reason"]]),
        "<p>در هر چهار مقایسه، مدل نتیجه را نامطمئن دانست. متن VirnetX در رتبهٔ اول بازیابی شد، اما مدل در توضیح انگلیسی به اشتباه جهت حکم را وارونه کرد. طبق گزارش اپل، خسارت علیه اپل تعیین شده است. این خطا ضرورت تطبیق عبارت شاهد با متن اصلی را نشان می‌دهد. پیام فیسبوک و پروندهٔ اپیک هر دو دربارهٔ انحصارند، ولی طرف دعوا متفاوت است. اشاره به تغییر سند وکالت نیز به‌تنهایی وقوع دعوای اپیک را نشان نمی‌دهد. جفت‌های پیشنهادی مدل نیاز به داوری دارند.</p>",
    ]


def conclusion():
    return [
        "<p><b>ادامهٔ مطالعهٔ امکان‌سنجی توصیه می‌شود.</b> توانسته‌ایم متن پیام و سند را به هم مرتبط کنیم و یک مورد تقدم بر ثبت رسمی را از واکنش به خبر عمومی تفکیک کنیم. هنوز قدرت پیش‌بینی افزودهٔ پیام‌ها و کشف پیش از خبر عمومی اندازه‌گیری نشده است.</p>",
        "<h3>آزمون بعدی</h3><p>در پنل ۱ تا ۳۰ ژانویهٔ اپل فقط چهار روز سابقهٔ کامل هفت‌روزه دارند. سابقهٔ SEC از ژوئیهٔ ۲۰۲۰ آغاز می‌شود و برای هیچ‌یک از این ۳۰ روز، مبنای ۳۶۵روزه را تأمین نمی‌کند. ابتدا اسناد قبلی را تکمیل و رویدادهای جدید یا تشدیدشده را مستقل از پیام‌ها داوری کنید. روزهای حل‌نشده برچسب صفر نمی‌گیرند.</p>",
        "<p>برای آزمون اصلی، در روزهای مشترک با پوشش کافی، پیش‌بینی افشای ۳۰ روز آینده بر مبنای اسناد قبلی و اخبار مستقل را با افزودن حجم پیام، احساسات و سپس محتوای ریسک مقایسه کنید. رویدادهای تکراری را گروه‌بندی کنید و افق‌های هم‌پوشان را در مرز آموزش و آزمون حذف کنید. معیارها شامل دقت هشدار، یادآوری و هشدار کاذب به ازای هر شرکت و ماه است. داده‌های این ارائه برای برآورد این شاخص‌ها کافی نیستند.</p>",
    ]


def panels(number):
    return [coverage, analysis, filings, matching, conclusion][number - 4]()
