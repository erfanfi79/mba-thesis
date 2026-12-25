"""Rebuild private notebooks and a self-contained HTML from saved pilot evidence."""

from pathlib import Path
from zipfile import ZIP_DEFLATED, ZipFile

import nbformat

from research_pipeline.notebook.execution import execute_offline
from research_pipeline.pilots.apple.artifacts import OUT
from research_pipeline.pilots.apple.report import TITLES, panels
from research_pipeline.pilots.presentation import STYLE


def main():
    root = Path.cwd()
    out = OUT / "notebooks"
    out.mkdir(parents=True, exist_ok=True)
    sections = {}
    for n, title in TITLES.items():
        (path,) = Path("notebooks").glob(f"{n:02}_*.ipynb")
        nb = nbformat.read(path, 4)
        execute_offline(nb, root)
        nbformat.validate(nb)
        nbformat.write(nb, out / path.name)
        sections[n] = f"<section><h2>{title}</h2>" + "".join(panels(n)) + "</section>"
    page = (
        """<!doctype html><html dir="rtl" lang="fa"><meta charset="utf-8">
    <meta name="viewport" content="width=device-width, initial-scale=1"><title>امکان‌سنجی تشخیص ریسک بنیادی اپل</title>
    <style>"""
        + STYLE
        + """</style><body><header>پایان‌نامهٔ مدیریت کسب‌وکار · پایلوت اپل · ۲۶ دسامبر ۲۰۲۶
    <h1>ردیابی ریسک‌های بنیادی از گفت‌وگوی سرمایه‌گذاران تا گزارش رسمی</h1>
    <p>در نمونهٔ VirnetX، پیام ۳٫۲۲ روز زودتر از گزارش اپل منتشر شد. طرف دعوا پیش‌تر خبر حکم را اعلام کرده بود.</p></header>"""
    )
    page += "".join(sections[n] for n in (8, 4, 5, 6, 7))
    page += "<section>منابع محاسبه · آرشیو دانشگاهی Stocktwits، دو استخراج اپل در ژانویهٔ ۲۰۲۱، اسناد EDGAR و خروجی تحلیل نمونه. این گزارش شامل گزیدهٔ پیام‌ها برای بررسی پژوهشی است.</section></body></html>"
    (OUT / "report_fa.html").write_text(page)
    with ZipFile(OUT / "manual_upload.zip", "w", ZIP_DEFLATED) as z:
        for path in sorted((OUT / "upload").glob("*.json")):
            z.write(path, path.name)
        z.write(OUT / "example.json", "answer_example_only.json")
        z.writestr(
            "README_FA.txt",
            "برای آزمون ابتدا فقط demo.json را بارگذاری کنید. پاسخ را با answer_example_only.json مقایسه کنید. سپس هر بار یک فایل batch را بفرستید. نمونهٔ نمایشی زیرمجموعهٔ ۵۰۰ پیام است. پاسخ را به شکل آرایهٔ JSON و با همان نام فایل در پوشه‌ای جدا ذخیره کنید.",
        )


if __name__ == "__main__":
    main()
