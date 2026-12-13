"""Build the Tubes manuscript using the supplied Week 11 Word document."""

from copy import deepcopy
from pathlib import Path
import re
import shutil
import subprocess
from tempfile import TemporaryDirectory
from zipfile import ZipFile

from docx import Document
from docx.enum.table import WD_TABLE_ALIGNMENT
from docx.enum.text import WD_ALIGN_PARAGRAPH as Align
from docx.oxml import OxmlElement
from docx.oxml.ns import qn
from docx.opc.constants import RELATIONSHIP_TYPE as RT
from docx.shared import Pt, Twips, RGBColor
from pypdf import PdfReader
import reportlab
from reportlab.pdfbase import pdfmetrics
from reportlab.pdfbase.ttfonts import TTFont
from reportlab.pdfgen.canvas import Canvas
from reportlab.lib.colors import HexColor

ROOT = Path(__file__).resolve().parents[1]
TEMPLATE = ROOT / "docs/TugasMinggu11_BIG-DATA_TK47G06_101032330094-101032300131.docx"
NAME = "TUBES_BIGDATA_101032330094_101032300131"
WIDTH = 7937  # twips, text block of the Week 11 report


def tag(element_name, **attrs):
    element = OxmlElement("w:" + element_name)
    for key, value in attrs.items():
        element.set(qn("w:" + key), str(value))
    return element


def rich(p, text, size=12, bold=False):
    for part in re.split(r"(\*[^*]+\*|~[^~]+~)", str(text)):
        if not part:
            continue
        marked = part[0] in "*~"
        run = p.add_run(part[1:-1] if marked else part)
        if part[0] == "*":
            run.italic = True
        if part[0] == "~":
            run.font.name = "Courier New"
            run.font.size = Pt(size - 1)
        elif size != 12:
            run.font.size = Pt(size)
        if bold:
            run.bold = True


def link(p, label, url):
    rel = p.part.relate_to(url, RT.HYPERLINK, is_external=True)
    h = tag("hyperlink")
    h.set(qn("r:id"), rel)
    run = p.add_run(label)
    run.font.color.rgb = RGBColor.from_string("163F64")
    run.underline = True
    h.append(run._r)
    p._p.append(h)


def diagram(folder, kind):
    """Draw the pipeline and warehouse relationships at the width of the page."""
    for name, face in [("Vera", "Vera.ttf"), ("VeraBold", "VeraBd.ttf")]:
        pdfmetrics.registerFont(TTFont(name, str(Path(reportlab.__file__).parent / "fonts" / face)))
    arch = kind == "architecture"
    height = 276 if arch else 232
    base = folder / kind
    c = Canvas(str(base.with_suffix(".pdf")), pagesize=(396, height), invariant=True)
    ink = "#193448"

    def node(x, y, w, title, label, color="#EFF3F6"):
        c.setStrokeColor(HexColor("#5C7281"))
        c.setLineWidth(0.65)
        c.setFillColor(HexColor(color))
        c.roundRect(x, height - y - 34, w, 34, 3, stroke=1, fill=1)
        c.setFillColor(HexColor(ink))
        for dy, text, font, size in ((13, title, "VeraBold", 9), (25, label, "Vera", 8.2)):
            if c.stringWidth(text, font, size) > w - 4:
                raise ValueError(text)
            c.setFont(font, size)
            c.drawCentredString(x + w / 2, height - y - dy, text)

    def arrow(x, y, x2, y2):
        c.setStrokeColor(HexColor("#40586B"))
        c.setLineWidth(0.9)
        path = c.beginPath()
        path.moveTo(x, height - y)
        if x != x2:
            mid = height - (y + y2) / 2 + (11 if x == 316 else 0)
            path.lineTo(x, mid)
            path.lineTo(x2, mid)
        path.lineTo(x2, height - y2)
        c.drawPath(path)
        for delta in (-2.5, 2.5):
            c.line(x2, height - y2, x2 + delta, height - y2 + 4)

    if arch:
        node(1, 1, 394, "Sumber data", "MTA Ridership, ERA5, jurnal GTFS-RT, jadwal dan peta stasiun")
        arrow(198, 35, 198, 48)
        node(
            1,
            48,
            394,
            "Ekstraksi dan penyimpanan berkas asli",
            "CSV, JSON dan arsip historis diperiksa dengan manifest SHA-256",
        )
        for x in (97, 299):
            arrow(198, 82, x, 99)
            arrow(x, 133, x, 146)
            arrow(x, 180, x, 193)
        for x, col, rows in (
            (
                1,
                "#E9F4F1",
                [
                    ("ETL  /  Python dan DuckDB", "Pembersihan dan pencocokan data"),
                    ("PyArrow dan Parquet", "Agregasi dan penghitungan fitur"),
                    ("PostgreSQL", "tubes_etl"),
                ],
            ),
            (
                203,
                "#ECF1FA",
                [
                    ("ELT  /  PostgreSQL", "COPY ke tubes_elt_raw"),
                    ("Transformasi SQL", "tubes_elt_staging"),
                    ("PostgreSQL", "tubes_elt_mart"),
                ],
            ),
        ):
            for i, row in enumerate(rows):
                node(x, 99 + 47 * i, 192, *row, col)
        arrow(97, 227, 97, 241)
        arrow(299, 227, 299, 241)
        arrow(222, 227, 173, 241)
        node(1, 241, 192, "Validasi lintas jalur", "Fakta detail, fakta per jam dan fitur")
        node(203, 241, 192, "Apache Superset", "Tiga tampilan agregat dari mart ELT")
    else:
        node(1, 1, 124, "dim_fare", "12 pasangan tarif")
        node(136, 1, 124, "dim_station", "428 kompleks")
        node(271, 1, 124, "dim_date", "59 tanggal")
        for a, b in [(63, 36), (183, 99), (213, 246), (316, 160), (348, 348)]:
            arrow(a, 35, b, 90)
        node(1, 90, 190, "fact_ridership_detail", "3.517.710 baris, 19 kolom", "#E9F4F1")
        node(205, 90, 190, "fact_station_hour", "597.660 baris, 15 kolom", "#E9F4F1")
        arrow(300, 124, 300, 179)
        node(205, 179, 190, "station_features", "597.660 baris, 14 kolom", "#ECF1FA")
        c.setFillColor(HexColor(ink))
        c.setFont("Vera", 9)
        c.drawString(4, height - 174, "Dimensi ke fakta     1 ke banyak")
        c.drawString(4, height - 189, "Fakta jam ke fitur    1 ke 1")
    c.showPage()
    c.save()
    subprocess.run(
        ["pdftoppm", "-singlefile", "-r", "320", "-png", str(base.with_suffix(".pdf")), str(base)], check=True
    )
    return base.with_suffix(".png")


def squash(text):
    return re.sub(r"\s+", "", text.replace("~", "").replace("*", ""))


class Manuscript:
    def __init__(self):
        self.doc = d = Document(TEMPLATE)
        self.contents = []
        self.captions = []
        self.toc_nodes = []
        self.images = []
        self.letter = 0
        self.tab = self.fig = 0
        ps = d.paragraphs
        for i, replacements in {
            0: ["LAPORAN TUGAS BESAR"],
            2: ["PERBANDINGAN ", "ETL DAN ELT"],
            3: ["UNTUK ANALISIS PENUMPANG, CUACA"],
            4: ["DAN KETERLAMBATAN KERETA", "MTA SUBWAY NEW YORK"],
            5: ["Periode Januari dan Februari 2026", ""],
        }.items():
            for run, value in zip(ps[i].runs, replacements):
                run.text = value
            if i == 4:
                ps[i].runs[0].add_break()
                ps[i].runs[0].add_text(replacements[1])
        self.toc_title = ps[15]._p
        self.lines = [deepcopy(ps[i]._p) for i in (16, 17)]
        self.toc_end = deepcopy(d.sections[1]._sectPr)
        portrait = deepcopy(d.sections[2]._sectPr)
        body = d._element.body
        for el in list(self.toc_title.itersiblings()):
            body.remove(el)
        body.append(portrait)
        # Drop the weekly screenshots and link targets. Preserve the embedded university logo.
        logo = ps[6]._p.xpath(".//a:blip/@r:embed")[0]
        for rid, rel in list(d.part.rels.items()):
            if rel.reltype == RT.HYPERLINK or (rel.reltype == RT.IMAGE and rid != logo):
                d.part.drop_rel(rid)
        d.core_properties.title = "Perbandingan ETL dan ELT untuk analisis MTA Subway New York"
        d.core_properties.author = "Muhammad Abil Khoiri dan Firdaus Arif Ramadhani"
        d.core_properties.subject = "Tugas Besar Big Data, TK47G06, 2026"
        d.core_properties.comments = ""
        settings = d.settings.element
        for e in settings.xpath("./w:updateFields"):
            settings.remove(e)
        settings.append(tag("updateFields", val="true"))

    def heading(self, title, level=1, new=False):
        i = len(self.contents) + 1
        p = self.doc.add_paragraph()
        p._p.get_or_add_pPr().append(tag("pStyle", val=f"Heading{level}"))
        if level == 1:
            p.alignment = Align.CENTER
        p.paragraph_format.keep_with_next = True
        if new and i > 1:
            p.paragraph_format.page_break_before = True
        if level < 3:
            self.contents.append((title, level))
            p._p.append(tag("bookmarkStart", id=i, name=f"_Toc{i:03}"))
        rich(p, title)
        if level < 3:
            p._p.append(tag("bookmarkEnd", id=i))

    def chapter(self, number, title):
        self.letter = number
        self.tab = self.fig = 0
        self.heading(f"BAB {('I', 'II', 'III', 'IV', 'V', 'VI')[number - 1]}\n{title}", new=True)

    def extra(self, title, letter):
        self.letter = letter
        self.tab = self.fig = 0
        self.heading(title, new=True)

    def sub(self, title, new=False):
        self.heading(title, 2, new)

    def part(self, title, new=False):
        self.heading(title, 3, new)

    def para(self, text):
        p = self.doc.add_paragraph()
        p.alignment = Align.JUSTIFY
        f = p.paragraph_format
        f.first_line_indent = Twips(720)
        f.line_spacing = 1.5
        f.space_after = Pt(6)
        f.widow_control = True
        rich(p, text)
        return p

    def reference(self, index, name, title, url):
        p = self.doc.add_paragraph()
        f = p.paragraph_format
        f.left_indent = Pt(23)
        f.first_line_indent = Pt(-23)
        f.line_spacing = 1.15
        f.space_after = Pt(10)
        f.keep_together = True
        rich(p, f"[{index}]  {name}. ")
        link(p, title, url)
        p.add_run(".")

    def caption(self, kind, idx, title):
        p = self.doc.add_paragraph()
        p.alignment = Align.CENTER
        f = p.paragraph_format
        f.keep_together = True
        f.keep_with_next = kind == "Tabel"
        f.space_before = Pt(9 if f.keep_with_next else 3)
        f.space_after = Pt(4 if f.keep_with_next else 9)
        prefix = f"{kind} {self.letter}.{idx}"
        rich(p, prefix + " ", 11, True)
        rich(p, title, 11)
        return prefix + " " + title

    def table(self, title, widths, headers, rows, numeric=()):
        self.tab += 1
        cap = self.caption("Tabel", self.tab, title)
        full = [headers, *rows]
        self.captions.append((cap, "".join(map(str, full[-1]))))
        widths = [round(WIDTH * x / sum(widths)) for x in widths]
        widths[-1] += WIDTH - sum(widths)
        t = self.doc.add_table(rows=len(full), cols=len(widths))
        t.alignment = WD_TABLE_ALIGNMENT.CENTER
        t.autofit = False
        pr = t._tbl.tblPr
        borders = tag("tblBorders")
        for k in ["top", "left", "bottom", "right", "insideH", "insideV"]:
            borders.append(tag(k, val="single", sz=4, color="8C8C8C"))
        pr.append(borders)
        pad = tag("tblCellMar")
        for k, v in [("top", 50), ("bottom", 50), ("left", 90), ("right", 90)]:
            pad.append(tag(k, w=v, type="dxa"))
        pr.append(pad)
        for col, w in zip(t.columns, widths):
            col.width = Twips(w)
        for i, (tr, row) in enumerate(zip(t.rows, full)):
            assert len(row) == len(widths), title
            tp = tr._tr.get_or_add_trPr()
            tp.append(tag("cantSplit"))
            if i == 0:
                tp.append(tag("tblHeader"))
            for j, (cell, text, w) in enumerate(zip(tr.cells, row, widths)):
                cell.width = Twips(w)
                if i == 0:
                    cell._tc.get_or_add_tcPr().append(tag("shd", fill="E7E6E6"))
                p = cell.paragraphs[0]
                p.alignment = Align.CENTER if not i else (Align.RIGHT if j in numeric else Align.LEFT)
                p.paragraph_format.keep_with_next = i < len(full) - 1
                p.paragraph_format.space_after = Pt(0)
                p.paragraph_format.line_spacing = 1
                rich(p, text, 9.5, i == 0)
        self.doc.add_paragraph().paragraph_format.line_spacing = Pt(7)

    def picture(self, source, title, width=395, *, visible_height=1):
        self.fig += 1
        p = self.doc.add_paragraph()
        p.alignment = Align.CENTER
        p.paragraph_format.keep_with_next = True
        p.paragraph_format.space_before = Pt(6)
        p.paragraph_format.space_after = Pt(2)
        pic = p.add_run().add_picture(str(source), width=Pt(width))
        if visible_height != 1:
            # Use Word's non-destructive picture frame. The full screenshot stays in the DOCX.
            fill = pic._inline.graphic.graphicData.pic.blipFill
            rect = OxmlElement("a:srcRect")
            rect.set("b", str(round(100000 * (1 - visible_height))))
            fill.insert(1, rect)
            pic.height = round(pic.height * visible_height)
        pic._inline.docPr.set("descr", title)
        self.images.append(self.caption("Gambar", self.fig, title))

    def contents_page(self):
        prev = self.toc_title
        for i, (title, level) in enumerate(self.contents, 1):
            row = deepcopy(self.lines[level - 1])
            a = row.xpath("./w:hyperlink")[0]
            a.set(qn("w:anchor"), f"_Toc{i:03}")
            text = row.xpath(".//w:t")
            text[0].text = title.replace("\n", " ").replace("*", "")
            text[-1].text = "0"
            self.toc_nodes.append(text[-1])
            prev.addnext(row)
            prev = row
        prev.pPr.append(self.toc_end)

    def save(self, target):
        # Keep the template's unaffected package parts exactly as supplied.
        temp = target.with_suffix(".work.docx")
        self.doc.save(temp)
        with ZipFile(TEMPLATE) as src, ZipFile(temp) as draft, ZipFile(target, "w") as out:
            for part in draft.infolist():
                name = part.filename
                if (
                    name in src.namelist()
                    and name
                    not in {
                        "docProps/core.xml",
                        "word/document.xml",
                        "word/_rels/document.xml.rels",
                        "word/settings.xml",
                        "[Content_Types].xml",
                    }
                    and not name.startswith("word/media/")
                ):
                    out.writestr(src.getinfo(name), src.read(name))
                else:
                    out.writestr(part, draft.read(name))
        temp.unlink()

    def publish(self, target, editable=None):
        editable = editable or target.with_suffix(".docx")
        editable.parent.mkdir(parents=True, exist_ok=True)
        self.contents_page()
        target.parent.mkdir(parents=True, exist_ok=True)
        with TemporaryDirectory() as tmp:
            folder = Path(tmp)
            manuscript = folder / (target.stem + ".docx")
            for _ in range(3):
                self.save(manuscript)
                pdf = manuscript.with_suffix(".pdf")
                pdf.unlink(missing_ok=True)
                subprocess.run(
                    [
                        "soffice",
                        "--headless",
                        "-env:UserInstallation=" + (folder / "profile").as_uri(),
                        "--convert-to",
                        "pdf",
                        "--outdir",
                        str(folder),
                        str(manuscript),
                    ],
                    check=True,
                    capture_output=True,
                )
                reader = PdfReader(pdf)
                pages = [squash(p.extract_text()) for p in reader.pages]
                start = next(i for i, s in enumerate(pages) if i > 1 and re.match(r"^1?BABIPENDAHULUAN", s))
                cursor = start
                moved = False
                for (title, _level), number in zip(self.contents, self.toc_nodes):
                    where = next((i for i in range(cursor, len(pages)) if squash(title) in pages[i]), None)
                    if where is None:
                        raise ValueError("Heading not found in rendered document: " + title)
                    cursor = where
                    value = str(where - start + 1)
                    moved |= number.text != value
                    number.text = value
                if not moved:
                    break
            else:
                raise ValueError("Unstable pagination")
            links = sum(len(p.get("/Annots", [])) for p in reader.pages[1:start])
            if links < len(self.contents):
                raise ValueError("Missing links in the table of contents")
            # LibreOffice may group links by style, so read them in physical page order.
            destinations = [
                a.get_object()["/Dest"][0].idnum
                for page in reader.pages[1:start]
                for a in sorted(page.get("/Annots", []), key=lambda item: -item.get_object()["/Rect"][1])
                if "/Dest" in a.get_object()
            ]
            expected = [
                reader.pages[start + int(n.text) - 1].indirect_reference.idnum for n in self.toc_nodes
            ]
            if destinations != expected:
                raise ValueError("Contents links do not point to their printed page numbers")
            for cap, last in self.captions:
                if not any(squash(cap) in s and squash(last)[:9] in s for s in pages[start:]):
                    raise ValueError("Split table or missing caption: " + cap)
            for cap in self.images:
                if not any(
                    squash(cap) in text and len(reader.pages[i].images) for i, text in enumerate(pages)
                ):
                    raise ValueError("Figure separated from its caption: " + cap)
            for i, text in enumerate(pages[start:], 1):
                if not (text.startswith(str(i)) or text.endswith(str(i))):
                    raise ValueError(f"Page number mismatch at {i}")
            shutil.copyfile(manuscript, editable)
            shutil.copyfile(pdf, target)
            print(
                f"{len(pages)} pages, {len(self.contents)} entries, {len(self.captions)} tables, {len(self.images)} figures"
            )
