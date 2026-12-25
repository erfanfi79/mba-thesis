"""EDGAR ticker resolution, dated submissions, original filings and text derivatives."""

from __future__ import annotations

import json
import re
import time
from pathlib import Path
from urllib.parse import quote, urljoin

from bs4 import BeautifulSoup

from ..storage.raw import Archive, date_window, http_chunks, ticker_name
from ..settings import sec_agent
from ..storage.warehouse import release, rows_table, staging

FORMS = ("10-K", "10-Q", "8-K", "10-K/A", "10-Q/A", "8-K/A")
SUBMISSIONS = "https://data.sec.gov/submissions/"
TICKERS = "https://www.sec.gov/files/company_tickers.json"


def filing_text(html: bytes, form: str) -> tuple[str, list[dict]]:
    soup = BeautifulSoup(html, "html.parser")
    for tag in soup.find_all(["script", "style", "ix:hidden", "ix:header"]):
        tag.decompose()
    for tag in soup.find_all(["p", "div", "tr", "h1", "h2", "h3", "br"]):
        tag.insert_before("\n")
    lines = [" ".join(line.split()) for line in soup.get_text(" ").splitlines()]
    text = "\n".join(line for line in lines if line)
    # Require headings on their own logical line. Reject short TOC-only spans.
    matches = list(re.finditer(r"(?im)^item\s+(\d+(?:\.\d+|[a-z])?)\b[^\n]*", text))
    sections = {}
    base = form.split("/")[0]
    for i, m in enumerate(matches):
        item = m[1].upper()
        if base == "8-K":
            if "." not in item:
                continue
        else:
            headings = {"1A": r"risk\s+factors"}
            if base == "10-K":
                headings.update(
                    {"7": r"management.{0,60}discussion", "7A": r"market\s+risk"}
                )
            if item not in headings or not re.search(
                headings[item], m[0], re.IGNORECASE
            ):
                continue
        if base == "10-Q":
            parts = re.findall(r"(?im)^part\s+(II|I)\b", text[: m.start()])
            if not parts or parts[-1].upper() != "II":
                continue
        stop = next(
            (
                heading.start()
                for heading in matches[i + 1 :]
                if heading[1].upper() != item
            ),
            len(text),
        )
        block = text[m.start() : stop].strip()
        if len(block) - len(m[0]) >= 80 and len(block) > len(sections.get(item, "")):
            sections[item] = block
    return text, [{"item": k, "section_text": v} for k, v in sections.items()]


class SECProvider:
    def __init__(
        self, root: Path, user_agent: str | None = None, transport=http_chunks
    ):
        user_agent = user_agent or sec_agent(root)
        if not re.search(r"[\w.+-]+@[\w.-]+\.[A-Za-z]{2,}", user_agent or ""):
            raise ValueError(
                "Set SEC_USER_AGENT to a research identifier and authorized contact email"
            )
        self.root, self.archive = root.resolve(), Archive(root)
        self.user_agent, self.transport, self.last_request = user_agent, transport, 0.0

    def _fetch(self, url, folder, name, reuse=False):
        def load():
            time.sleep(max(0, self.last_request + 0.25 - time.monotonic()))
            self.last_request = time.monotonic()
            yield from self.transport(
                url,
                headers={"User-Agent": self.user_agent, "Accept-Encoding": "identity"},
            )

        entry = self.archive.capture("SEC EDGAR", url, folder, name, load, reuse=reuse)
        return entry, self.root / entry["local_path"]

    def exhibit_99_1(self, filing):
        """Resolve the primary 8-K's explicitly linked Exhibit 99.1, if present."""
        original = self.root / filing.local_file_path
        soup = BeautifulSoup(original.read_bytes(), "html.parser")
        for link in soup.select("a[href]"):
            href = link["href"]
            cell = link.find_parent("tr")
            label = (
                cell.get_text(" ", strip=True)
                if cell
                else link.get_text(" ", strip=True)
            )
            present = re.search(r"\b99\.(?:0?1)\b", label) or re.search(
                r"ex99[._-]?0?1", href, re.IGNORECASE
            )
            if not present or not re.fullmatch(r"[\w.-]+\.html?", href, re.IGNORECASE):
                continue
            url = urljoin(filing.source_url, href)
            dest = (
                Path("sec_filings")
                / filing.ticker
                / "8-K"
                / filing.accession_number
                / "exhibits"
            )
            entry, path = self._fetch(url, dest, href, reuse=True)
            text, _ = filing_text(path.read_bytes(), "8-K")
            return {
                "accession_number": filing.accession_number,
                "exhibit": "99.1",
                "source_url": url,
                "local_file_path": entry["local_path"],
                "sha256": entry["sha256"],
                "exhibit_text": text,
            }
        return None

    def download(self, ticker, start_date, end_date, forms=("10-K", "10-Q", "8-K")):
        ticker = ticker_name(ticker)
        first, last = date_window(start_date, end_date)
        if not forms or set(forms) - set(FORMS):
            raise ValueError("Unsupported SEC filing form")
        folder = Path("sec_filings") / ticker
        origins = []

        def metadata(url, name, dest):
            entry, path = self._fetch(url, dest, name)
            origins.append(entry["local_path"])
            return json.loads(path.read_bytes())

        mapping = metadata(
            TICKERS, "company_tickers.json", Path("sec_filings/metadata")
        )
        ids = {
            int(v["cik_str"]) for v in mapping.values() if v["ticker"].upper() == ticker
        }
        if len(ids) != 1:
            raise ValueError(f"No unambiguous SEC ticker match for {ticker}")
        cik = str(ids.pop()).zfill(10)
        name = f"CIK{cik}.json"
        data = metadata(SUBMISSIONS + name, name, folder / "metadata")
        if int(data["cik"]) != int(cik):
            raise ValueError("Submission CIK differs from ticker mapping")
        batches = [data["filings"]["recent"]]
        for extra in data["filings"].get("files", []):
            if (
                extra["filingFrom"] <= last.isoformat()
                and extra["filingTo"] >= first.isoformat()
            ):
                name = extra["name"]
                if not re.fullmatch(r"CIK\d{10}-submissions-\d+\.json", name):
                    raise ValueError("Unexpected SEC submissions filename")
                batches.append(metadata(SUBMISSIONS + name, name, folder / "metadata"))
        filings, sections, seen = [], [], set()
        duplicates = 0
        for batch in batches:
            n = len(batch["accessionNumber"])
            if any(
                not isinstance(col, list) or len(col) != n for col in batch.values()
            ):
                raise ValueError("Misaligned SEC submission columns")
            for i, accession in enumerate(batch["accessionNumber"]):
                form, day = batch["form"][i], batch["filingDate"][i]
                if (
                    form not in forms
                    or not first.isoformat() <= day <= last.isoformat()
                ):
                    continue
                if accession in seen:
                    duplicates += 1
                    continue
                seen.add(accession)
                doc = batch["primaryDocument"][i]
                if (
                    not re.fullmatch(r"\d{10}-\d{2}-\d{6}", accession)
                    or not re.fullmatch(r"[\w.-]+", doc)
                    or doc in (".", "..")
                ):
                    raise ValueError("Invalid SEC accession or primary document")
                url = f"https://www.sec.gov/Archives/edgar/data/{int(cik)}/{accession.replace('-', '')}/{quote(doc)}"
                entry, path = self._fetch(
                    url, folder / form.replace("/", "-") / accession, doc, reuse=True
                )
                body, items = filing_text(path.read_bytes(), form)
                if not body.strip():
                    raise ValueError(
                        f"No readable filing text for {accession}; original retained"
                    )
                filings.append(
                    {
                        "cik": cik,
                        "ticker": ticker,
                        "company_name": data["name"],
                        "accession_number": accession,
                        "filing_type": form,
                        "filing_date": day,
                        "accepted_datetime": batch.get(
                            "acceptanceDateTime", [None] * n
                        )[i]
                        or None,
                        "report_period": batch.get("reportDate", [None] * n)[i] or None,
                        "primary_document": doc,
                        "source_url": url,
                        "local_file_path": entry["local_path"],
                        "sha256": entry["sha256"],
                        "download_timestamp": entry["download_timestamp"],
                        "filing_text": body,
                        "section_status": "candidate"
                        if items
                        else "no_validated_heading",
                    }
                )
                sections.extend(
                    dict(accession_number=accession, **item) for item in items
                )
        with staging(self.root) as (con, _):
            rows_table(
                con,
                "filings",
                """cik VARCHAR,ticker VARCHAR,company_name VARCHAR,accession_number VARCHAR,
                filing_type VARCHAR,filing_date DATE,accepted_datetime VARCHAR,report_period DATE,primary_document VARCHAR,
                source_url VARCHAR,local_file_path VARCHAR,sha256 VARCHAR,download_timestamp TIMESTAMPTZ,
                filing_text VARCHAR,section_status VARCHAR""",
                filings,
            )
            rows_table(
                con,
                "filing_sections",
                "accession_number VARCHAR,item VARCHAR,section_text VARCHAR",
                sections,
            )
            quality = {
                "cik": cik,
                "company_name": data["name"],
                "start": start_date,
                "end": end_date,
                "forms": list(forms),
                "metadata_sources": origins,
                "duplicate_accessions": duplicates,
                "missing_sections": sum(
                    f["section_status"] != "candidate" for f in filings
                ),
            }
            return release(
                self.root, ticker, "sec", con, ("filings", "filing_sections"), quality
            )
