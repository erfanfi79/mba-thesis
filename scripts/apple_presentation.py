"""Rebuild private notebooks and a self-contained HTML from saved pilot evidence."""

from pathlib import Path
from zipfile import ZIP_DEFLATED, ZipFile

import nbformat
from run_notebook import execute_offline

from research_pipeline.pilot import OUT
from research_pipeline.pilot_report import TITLES

STYLE = """
*{box-sizing:border-box}body{margin:auto;max-width:1060px;background:#f2f4f1;color:#183535;font:16px/2 Tahoma,Arial,sans-serif}
header,section{padding:24px clamp(16px,5vw,56px);background:white;border-bottom:1px solid #d6e4df}
header{background:#113f41;color:white;border-bottom:6px solid #daae62}
h1,h2,h3{line-height:1.6}h2,h3,a{color:#10655f}blockquote{padding:1em;background:#f4f7f5;border-left:3px solid #b48947;margin:1rem 0}
.scroll{overflow:auto}table{width:100%;border-collapse:collapse;font-size:14px;line-height:1.65}
th,td{text-align:start;padding:9px;vertical-align:top;border-bottom:1px solid #dce5df;unicode-bidi:plaintext}
th{background:#e2eee8}tr:nth-child(even){background:#f8faf8}img{display:block;margin:auto}
@media print{body{font-size:11pt}section{padding:8px}header{color:#122;background:white}tr,blockquote,img{break-inside:avoid}.scroll{overflow:visible}table{font-size:9pt;overflow-wrap:anywhere}h2,h3{break-after:avoid}}
"""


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
        parts = [
            o.data["text/html"]
            for c in nb.cells
            if c.cell_type == "code"
            for o in c.outputs
            if "text/html" in o.get("data", {})
        ]
        if len(parts) < 3:
            raise ValueError(f"Missing outputs in {path}")
        sections[n] = f"<section><h2>{title}</h2>" + "".join(parts[:3]) + "</section>"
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
