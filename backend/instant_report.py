
"""Professional instant PDF report for Pipeline Autopilot.

Uses live database records and ReportLab.
Compatible with: await build_instant_pdf(client=None)
"""

import io
from collections import Counter
from datetime import datetime, timezone, timedelta
from pathlib import Path
from xml.sax.saxutils import escape

from reportlab.pdfbase import pdfmetrics
from reportlab.pdfbase.ttfonts import TTFont
from reportlab.lib import colors
from reportlab.lib.enums import TA_CENTER
from reportlab.lib.styles import getSampleStyleSheet, ParagraphStyle
from reportlab.lib.units import inch
from reportlab.platypus import (
    SimpleDocTemplate, Paragraph, Spacer, Table,
    TableStyle, PageBreak
)
from reportlab.graphics.shapes import (
    Drawing, Rect, String as _String, Circle, Line, PolyLine, Wedge, Polygon
)

import db


# --------------------------------------------------
# DESIGN SYSTEM
# --------------------------------------------------

NAVY = colors.HexColor("#19184E")
PURPLE = colors.HexColor("#8054F7")
GREEN = colors.HexColor("#0FBF96")
BLUE = colors.HexColor("#4E8AF7")
ORANGE = colors.HexColor("#F2A34A")
GREY = colors.HexColor("#74718E")
PALE = colors.HexColor("#F4F0FF")
BORDER = colors.HexColor("#E5DEFA")
WHITE = colors.white

CONTENT_WIDTH = 512

PALETTE = [
    PURPLE,
    BLUE,
    GREEN,
    ORANGE,
    colors.HexColor("#B6A1F9"),
    colors.HexColor("#E76A92"),
]


def safe(value):
    text = str(value if value is not None else "—")
    if PA_REGULAR == "Helvetica":
        text = text.replace("\u2192", ">").replace("\u00b7", "-").replace("\u2022", "-")
    return escape(text)


def number(value):
    try:
        return f"{int(value):,}"
    except (TypeError, ValueError):
        return "N/A"


def labelize(value):
    return str(value or "Unknown").replace("_", " ").title()


# --------------------------------------------------
# TYPOGRAPHY
# --------------------------------------------------

styles = getSampleStyleSheet()

font_dir = Path("/usr/share/fonts/truetype/dejavu")

if (font_dir / "DejaVuSans.ttf").exists():
    pdfmetrics.registerFont(
        TTFont("PA-Regular", str(font_dir / "DejaVuSans.ttf"))
    )
    pdfmetrics.registerFont(
        TTFont("PA-Bold", str(font_dir / "DejaVuSans-Bold.ttf"))
    )
    pdfmetrics.registerFontFamily(
        "PA-Regular",
        normal="PA-Regular",
        bold="PA-Bold",
        italic="PA-Regular",
        boldItalic="PA-Bold",
    )
else:
    pdfmetrics.registerFontFamily(
        "Helvetica",
        normal="Helvetica",
        bold="Helvetica-Bold",
    )

PA_REGULAR = (
    "PA-Regular"
    if "PA-Regular" in pdfmetrics.getRegisteredFontNames()
    else "Helvetica"
)

PA_BOLD = (
    "PA-Bold"
    if "PA-Bold" in pdfmetrics.getRegisteredFontNames()
    else "Helvetica-Bold"
)

styles.add(ParagraphStyle(
    name="PA_Brand",
    fontName=PA_BOLD,
    fontSize=15,
    leading=19,
    textColor=NAVY,
    spaceAfter=4,
))

styles.add(ParagraphStyle(
    name="PA_Title",
    fontName=PA_BOLD,
    fontSize=20,
    leading=25,
    textColor=NAVY,
    spaceAfter=6,
))

styles.add(ParagraphStyle(
    name="PA_Section",
    fontName=PA_BOLD,
    fontSize=13,
    leading=18,
    textColor=NAVY,
    spaceBefore=9,
    spaceAfter=6,
))

styles.add(ParagraphStyle(
    name="PA_Body",
    fontName=PA_REGULAR,
    fontSize=8.8,
    leading=13,
    textColor=NAVY,
    spaceAfter=4,
))

styles.add(ParagraphStyle(
    name="PA_Small",
    fontName=PA_REGULAR,
    fontSize=8,
    leading=12,
    textColor=GREY,
    spaceAfter=5,
))

styles.add(ParagraphStyle(
    name="PA_CardLabel",
    fontName=PA_REGULAR,
    fontSize=8,
    leading=11,
    textColor=GREY,
    alignment=TA_CENTER,
))

styles.add(ParagraphStyle(
    name="PA_CardValue",
    fontName=PA_BOLD,
    fontSize=20,
    leading=26,
    textColor=NAVY,
    alignment=TA_CENTER,
))

styles.add(ParagraphStyle(
    name="PA_Table",
    fontName=PA_REGULAR,
    fontSize=8,
    leading=12,
    textColor=NAVY,
))


def String(*args, **kwargs):
    kwargs.setdefault("fontName", PA_REGULAR)
    return _String(*args, **kwargs)


styles.add(ParagraphStyle(name="PA_H1", fontName=PA_BOLD, fontSize=12.5, leading=16, textColor=NAVY, spaceBefore=14, spaceAfter=5))
styles.add(ParagraphStyle(name="PA_Doc", fontName=PA_BOLD, fontSize=21, leading=26, textColor=NAVY, spaceAfter=3))
styles.add(ParagraphStyle(name="PA_Meta", fontName=PA_REGULAR, fontSize=8, leading=12, textColor=GREY, spaceAfter=2))
styles.add(ParagraphStyle(name="PA_Text", fontName=PA_REGULAR, fontSize=9.2, leading=14.2, textColor=colors.HexColor("#2B2A4A"), spaceAfter=7))
styles.add(ParagraphStyle(name="PA_Cap", fontName=PA_REGULAR, fontSize=8, leading=11.5, textColor=GREY, spaceBefore=2, spaceAfter=8))
styles.add(ParagraphStyle(name="PA_KL", fontName=PA_REGULAR, fontSize=7.3, leading=10, textColor=GREY))
styles.add(ParagraphStyle(name="PA_KV", fontName=PA_BOLD, fontSize=21, leading=26, textColor=NAVY))
styles.add(ParagraphStyle(name="PA_TH", fontName=PA_BOLD, fontSize=8, leading=11, textColor=NAVY))
styles.add(ParagraphStyle(name="PA_TD", fontName=PA_REGULAR, fontSize=8.6, leading=12.4, textColor=colors.HexColor("#2B2A4A")))


def paragraph(text, style="PA_Body"):
    return Paragraph(safe(text), styles[style])


def rich(text, style="PA_Body"):
    return Paragraph(text, styles[style])


# --------------------------------------------------
# REUSABLE COMPONENTS
# --------------------------------------------------

def panel(rows, widths=None, background="#F6F3FF", padding=12):
    table = Table(rows, colWidths=widths, hAlign="LEFT")

    table.setStyle(TableStyle([
        ("BACKGROUND", (0, 0), (-1, -1),
         colors.HexColor(background)),
        ("BOX", (0, 0), (-1, -1), 0.7, BORDER),
        ("VALIGN", (0, 0), (-1, -1), "MIDDLE"),
        ("LEFTPADDING", (0, 0), (-1, -1), padding),
        ("RIGHTPADDING", (0, 0), (-1, -1), padding),
        ("TOPPADDING", (0, 0), (-1, -1), 8),
        ("BOTTOMPADDING", (0, 0), (-1, -1), 8),
    ]))

    return table


def section(story, title):
    story.append(paragraph(title, "PA_Section"))


KPI_COLORS = [PURPLE, BLUE, GREEN, ORANGE]


def kpi_cards(story, items):
    cards = []

    for idx, (name, value) in enumerate(items):
        accent = KPI_COLORS[idx % len(KPI_COLORS)]
        value_style = ParagraphStyle(
            f"kv{idx}", parent=styles["PA_CardValue"], textColor=accent
        )
        card = Table(
            [
                [""],
                [paragraph(name.upper(), "PA_CardLabel")],
                [Paragraph(safe(value), value_style)],
            ],
            colWidths=[112],
            rowHeights=[4, None, None],
        )

        card.setStyle(TableStyle([
            ("BACKGROUND", (0, 0), (-1, 0), accent),
            ("BACKGROUND", (0, 1), (-1, -1), WHITE),
            ("BOX", (0, 0), (-1, -1), 0.7, BORDER),
            ("TOPPADDING", (0, 1), (-1, 1), 9),
            ("BOTTOMPADDING", (0, -1), (-1, -1), 9),
            ("TOPPADDING", (0, 0), (-1, 0), 0),
            ("BOTTOMPADDING", (0, 0), (-1, 0), 0),
        ]))

        cards.append(card)

    outer = Table(
        [cards],
        colWidths=[128] * len(cards),
        hAlign="LEFT",
    )

    outer.setStyle(TableStyle([
        ("VALIGN", (0, 0), (-1, -1), "TOP"),
        ("LEFTPADDING", (0, 0), (-1, -1), 0),
        ("RIGHTPADDING", (0, 0), (-1, -1), 16),
    ]))

    story.append(outer)
    story.append(Spacer(1, 9))


# --------------------------------------------------
# TWO SEPARATE RECOVERY LINE GRAPHS
# --------------------------------------------------

def recovery_trend(days):
    """Separated charts prevent identical series obscuring each other."""

    width, height = 485, 188
    drawing = Drawing(width, height)

    left = 43
    plot_width = 420

    xs = [
        left + i * plot_width / max(1, len(days) - 1)
        for i in range(len(days))
    ]

    series = [
        ("DETECTED INCIDENTS", 1, PURPLE, 108),
        ("AUTO-RECOVERED", 2, GREEN, 30),
    ]

    for title, index, color, base in series:
        maximum = max([row[index] for row in days] or [1]) or 1

        drawing.add(String(
            left, base + 58, title,
            fontName="Helvetica-Bold",
            fontSize=9,
            fillColor=color,
        ))

        for tick in range(3):
            y = base + tick * 22

            drawing.add(Line(
                left, y,
                left + plot_width, y,
                strokeColor=BORDER,
                strokeWidth=0.7,
                strokeDashArray=[3, 4],
            ))

            drawing.add(String(
                5, y - 3,
                str(round(maximum * tick / 2)),
                fontSize=8,
                fillColor=GREY,
            ))

        coords = []

        for i, row in enumerate(days):
            x = xs[i]
            y = base + 44 * row[index] / maximum

            coords.extend([x, y])

            drawing.add(Circle(
                x, y, 3,
                fillColor=color,
                strokeColor=WHITE,
                strokeWidth=0.7,
            ))

        if len(days) > 1:
            drawing.add(Polygon(
                [xs[0], base] + coords + [xs[-1], base],
                fillColor=colors.Color(color.red, color.green, color.blue, alpha=0.13),
                strokeColor=None,
            ))
            drawing.add(PolyLine(
                coords,
                strokeColor=color,
                strokeWidth=2.7,
                fillColor=None,
            ))

    for i, row in enumerate(days):
        drawing.add(String(
            xs[i] - 15,
            10,
            row[0],
            fontSize=8,
            fillColor=GREY,
        ))

    return drawing


# --------------------------------------------------
# INCIDENT DISTRIBUTION
# --------------------------------------------------

def distribution_items(counts):
    items = counts.most_common()
    return items if len(items) <= 6 else items[:5] + [('Other incidents', sum(v for _, v in items[5:]))]


def incident_donut(items):
    drawing = Drawing(485, 155)

    total = sum(value for _, value in items)

    if total == 0:
        drawing.add(String(
            140, 90,
            "No incidents recorded in this period",
            fontSize=11,
            fillColor=GREY,
        ))
        return drawing

    center_x = 95
    center_y = 90
    radius = 66
    angle = 90

    for i, (name, value) in enumerate(items[:6]):
        sweep = 360 * value / total

        if sweep > 0:
            drawing.add(Wedge(
                center_x,
                center_y,
                radius,
                angle - sweep,
                angle,
                fillColor=PALETTE[i % len(PALETTE)],
                strokeColor=WHITE,
                strokeWidth=1,
            ))

        angle -= sweep

    drawing.add(Circle(
        center_x, center_y, 37,
        fillColor=WHITE,
        strokeColor=None,
    ))

    drawing.add(String(
        center_x,
        center_y + 3,
        number(total),
        fontName=PA_BOLD,
        fontSize=16,
        textAnchor="middle",
        fillColor=NAVY,
    ))

    drawing.add(String(
        center_x,
        center_y - 13,
        "Incidents",
        fontSize=9,
        textAnchor="middle",
        fillColor=GREY,
    ))

    for i, (name, value) in enumerate(items[:6]):
        y = 152 - i * 25

        drawing.add(Circle(
            205, y, 5,
            fillColor=PALETTE[i % len(PALETTE)],
            strokeColor=None,
        ))

        drawing.add(String(
            219, y - 3,
            f"{labelize(name)[:23]}: {value:,}",
            fontSize=9,
            fillColor=NAVY,
        ))

    return drawing


# --------------------------------------------------
# DATA QUALITY GRAPH
# --------------------------------------------------

def quality_bar(share):
    drawing = Drawing(485, 52)

    value = max(0, min(100, share or 0))

    drawing.add(Rect(
        0, 14, 470, 17,
        rx=8,
        ry=8,
        fillColor=colors.HexColor("#EAE5F5"),
        strokeColor=None,
    ))

    if value > 0:
        drawing.add(Rect(
            0, 14,
            470 * value / 100, 17,
            rx=8,
            ry=8,
            fillColor=GREEN,
            strokeColor=None,
        ))

    drawing.add(String(
        0, 39,
        "Usable data",
        fontSize=9,
        fillColor=NAVY,
    ))

    drawing.add(String(
        470, 39,
        f"{value:.1f}%",
        textAnchor="end",
        fontName=PA_BOLD,
        fontSize=11,
        fillColor=GREEN,
    ))

    return drawing


# --------------------------------------------------
# EVIDENCE CHARTS
# --------------------------------------------------

def hbars(items, width=485, row=24, colors_list=None, total=None):
    """Horizontal bar chart: items = [(label, value)]."""
    items = [(k, v) for k, v in items]
    height = max(30, row * len(items) + 8)
    d = Drawing(width, height)
    top = max([v for _, v in items] or [1]) or 1
    label_w, num_w = 150, 56
    bar_w = width - label_w - num_w
    for i, (name, value) in enumerate(items):
        y = height - (i + 1) * row + 4
        color = (colors_list or PALETTE)[i % len(colors_list or PALETTE)]
        d.add(_String(0, y + 5, labelize(name)[:26], fontName=PA_REGULAR, fontSize=8.8, fillColor=NAVY))
        d.add(Rect(label_w, y, bar_w, 12, rx=6, ry=6, fillColor=colors.HexColor("#EFEAFB"), strokeColor=None))
        if value:
            d.add(Rect(label_w, y, max(8, bar_w * value / top), 12, rx=6, ry=6, fillColor=color, strokeColor=None))
        d.add(_String(width, y + 3, f"{value:,}", fontName=PA_BOLD, fontSize=9, fillColor=NAVY, textAnchor="end"))
    return d


def stacked_outcomes(parts, width=485):
    """One stacked bar: parts = [(label, value, color)] plus legend."""
    d = Drawing(width, 64)
    total = sum(v for _, v, _ in parts)
    if not total:
        d.add(String(0, 30, "No incidents recorded in this period", fontSize=10, fillColor=GREY))
        return d
    x = 0
    bar_w = width - 15
    for name, value, color in parts:
        w = bar_w * value / total
        if w > 0:
            d.add(Rect(x, 36, w, 18, fillColor=color, strokeColor=WHITE, strokeWidth=1.2))
            if w > 34:
                d.add(String(x + w / 2, 41, f"{100 * value / total:.0f}%", fontName=PA_BOLD, fontSize=8.5,
                             fillColor=WHITE, textAnchor="middle"))
        x += w
    lx = 0
    for name, value, color in parts:
        d.add(Circle(lx + 4, 14, 4, fillColor=color, strokeColor=None))
        label = f"{name}  {value:,}"
        d.add(String(lx + 13, 11, label, fontSize=8.5, fillColor=NAVY))
        lx += 22 + len(label) * 4.9
    return d


def runs_chart(runs, width=485, height=150):
    """Rows processed per ingest run (bars) with quarantined rows overlaid."""
    d = Drawing(width, height)
    if not runs:
        d.add(String(0, 70, "No pipeline runs recorded yet", fontSize=10, fillColor=GREY))
        return d
    left, base, plot_h = 34, 22, height - 38
    plot_w = width - left - 6
    top = max([max(r[1], 1) for r in runs]) or 1
    for tick in range(3):
        y = base + plot_h * tick / 2
        d.add(Line(left, y, left + plot_w, y, strokeColor=BORDER, strokeWidth=0.6, strokeDashArray=[3, 4]))
        d.add(String(left - 6, y - 3, f"{round(top * tick / 2):,}", fontSize=7.5, fillColor=GREY, textAnchor="end"))
    slot = plot_w / len(runs)
    bw = min(20, slot * 0.62)
    for i, (label, rows, quar) in enumerate(runs):
        x = left + i * slot + (slot - bw) / 2
        h = plot_h * rows / top
        d.add(Rect(x, base, bw, max(h, 1.5), rx=3, ry=3, fillColor=PURPLE, strokeColor=None))
        if quar:
            qh = plot_h * quar / top
            d.add(Rect(x, base, bw, max(qh, 1.5), rx=2, ry=2, fillColor=ORANGE, strokeColor=None))
        if len(runs) <= 12 or i % 2 == 0:
            d.add(String(x + bw / 2, 8, label, fontSize=7, fillColor=GREY, textAnchor="middle"))
    return d


# --------------------------------------------------
# PDF GENERATOR
# --------------------------------------------------

async def build_instant_pdf(client=None):
    now = datetime.now(timezone.utc)
    start = now - timedelta(days=7)

    pool = await db.get_pool()

    async with pool.acquire() as conn:
        pipelines = [
            dict(row)
            for row in await conn.fetch(
                """
                SELECT id, name, status, dag_id
                FROM public.pipelines
                ORDER BY name
                """
            )
        ]

        try:
            import settings_store
            pipelines = [settings_store.relabel_pipeline(x) for x in pipelines]
        except Exception:
            pass

        runs = [
            dict(row)
            for row in await conn.fetch(
                """
                SELECT dag_id, status, started_at,
                       rows_processed, rows_quarantined
                FROM public.pipeline_runs
                ORDER BY started_at DESC
                LIMIT 30
                """
            )
        ]

        groups = [
            dict(row)
            for row in await conn.fetch(
                """
                SELECT error_type, status, origin,
                       COUNT(*)::int AS total
                FROM public.audit_log
                WHERE created_at >= $1
                GROUP BY error_type, status, origin
                """,
                start,
            )
        ]

        daily = [
            dict(row)
            for row in await conn.fetch(
                """
                SELECT
                    date_trunc('day', created_at) AS day,
                    COUNT(*)::int AS incidents,
                    COUNT(*) FILTER (
                        WHERE status = 'auto_fixed'
                    )::int AS recovered
                FROM public.audit_log
                WHERE created_at >= $1
                GROUP BY 1
                ORDER BY 1
                """,
                start,
            )
        ]

        highlights = [
            dict(row)
            for row in await conn.fetch(
                """
                SELECT error_type, status,
                       outcome, created_at
                FROM public.audit_log
                WHERE created_at >= $1
                ORDER BY created_at DESC
                LIMIT 8
                """,
                start,
            )
        ]


    # METRICS

    healthy = sum(
        p["status"] == "healthy"
        for p in pipelines
    )

    ingest_runs = [
        r for r in runs
        if "ingest" in str(r.get("dag_id", "")).lower()
    ]

    latest = ingest_runs[0] if ingest_runs else (
        runs[0] if runs else {}
    )

    usable = latest.get("rows_processed")
    quarantined = latest.get("rows_quarantined")

    if (
        isinstance(usable, int)
        and isinstance(quarantined, int)
        and usable + quarantined > 0
    ):
        quality = 100 * usable / (usable + quarantined)
    else:
        quality = None

    total = sum(row["total"] for row in groups)
    origins = {kind: sum(r["total"] for r in groups if r.get("origin") == kind) for kind in ("observed", "simulated", "unknown")}

    recovered = sum(
        row["total"]
        for row in groups
        if row["status"] == "auto_fixed"
    )

    failed = sum(
        row["total"]
        for row in groups
        if row["status"] == "recovery_failed"
    )

    held_back = sum(
        row["total"]
        for row in groups
        if row["status"] in ("contained", "quarantined")
    )

    run_points = [
        (r["started_at"].strftime("%d %b") if r.get("started_at") else "",
         int(r.get("rows_processed") or 0),
         int(r.get("rows_quarantined") or 0))
        for r in reversed(ingest_runs[:14])
    ]

    recovery_rate = (
        100 * recovered / total
        if total > 0 else None
    )

    incident_types = Counter()

    for row in groups:
        incident_types[
            labelize(row.get("error_type"))
        ] += row["total"]

    daily_lookup = {
        row["day"].date(): row
        for row in daily
    }

    days = []

    for i in range(6, -1, -1):
        day = (now - timedelta(days=i)).date()
        record = daily_lookup.get(day, {})

        days.append((
            day.strftime("%b %d"),
            record.get("incidents", 0),
            record.get("recovered", 0),
        ))

    # DOCUMENT SETUP

    from reportlab.pdfgen import canvas as rl_canvas

    class NumberedCanvas(rl_canvas.Canvas):
        def __init__(self, *args, **kwargs):
            super().__init__(*args, **kwargs)
            self._saved = []

        def showPage(self):
            self._saved.append(dict(self.__dict__))
            self._startPage()

        def save(self):
            pages = len(self._saved)
            for state in self._saved:
                self.__dict__.update(state)
                self._chrome(pages)
                super().showPage()
            super().save()

        def _chrome(self, pages):
            width, height = self._pagesize
            self.saveState()
            self.setFillColor(PURPLE)
            self.rect(0, height - 5, width, 5, fill=1, stroke=0)
            self.setFont(PA_BOLD, 8)
            self.setFillColor(NAVY)
            self.drawString(50, height - 28, "PIPELINE AUTOPILOT")
            self.setFont(PA_REGULAR, 8)
            self.setFillColor(GREY)
            self.drawRightString(width - 50, height - 28, "Pipeline Health & Recovery Report")
            self.setStrokeColor(BORDER)
            self.setLineWidth(0.7)
            self.line(50, height - 36, width - 50, height - 36)
            self.line(50, 42, width - 50, 42)
            self.drawString(50, 29, "Confidential  |  Internal use only")
            self.drawRightString(width - 50, 29, f"Page {self._pageNumber} of {pages}")
            self.restoreState()

    buffer = io.BytesIO()

    doc = SimpleDocTemplate(
        buffer,
        pagesize=(8.5 * inch, 11 * inch),
        leftMargin=44,
        rightMargin=44,
        topMargin=62,
        bottomMargin=54,
        title="Pipeline Autopilot - Pipeline Health & Recovery Report",
        author="Pipeline Autopilot",
    )

    story = []

    def h1(number_, title):
        story.append(Paragraph(f"{number_}.  {safe(title)}", styles["PA_H1"]))
        rule = Table([[""]], colWidths=[CONTENT_WIDTH], rowHeights=[1])
        rule.setStyle(TableStyle([("LINEABOVE", (0, 0), (-1, 0), 0.8, BORDER)]))
        story.append(rule)
        story.append(Spacer(1, 5))

    def text(t):
        story.append(Paragraph(t, styles["PA_Text"]))

    def caption(t):
        story.append(Paragraph(t, styles["PA_Cap"]))

    def metrics(items):
        cells = [[
            [Paragraph(safe(label).upper(), styles["PA_KL"]), Paragraph(safe(value), styles["PA_KV"])]
            for label, value in items
        ]]
        t = Table(cells, colWidths=[CONTENT_WIDTH / len(items)] * len(items))
        t.setStyle(TableStyle([
            ("LINEABOVE", (0, 0), (-1, 0), 2.2, PURPLE),
            ("LINEAFTER", (0, 0), (-2, 0), 0.6, BORDER),
            ("LINEBELOW", (0, 0), (-1, 0), 0.6, BORDER),
            ("VALIGN", (0, 0), (-1, -1), "TOP"),
            ("TOPPADDING", (0, 0), (-1, -1), 9),
            ("BOTTOMPADDING", (0, 0), (-1, -1), 8),
            ("LEFTPADDING", (0, 0), (-1, -1), 12),
        ]))
        story.append(t)
        story.append(Spacer(1, 6))

    def grid_table(rows, widths, align_right=()):
        data = [[Paragraph(safe(c), styles["PA_TH"]) for c in rows[0]]]
        for r in rows[1:]:
            data.append([c if not isinstance(c, str) else Paragraph(c, styles["PA_TD"]) for c in r])
        t = Table(data, colWidths=widths, repeatRows=1)
        st = [
            ("LINEBELOW", (0, 0), (-1, 0), 1, NAVY),
            ("LINEBELOW", (0, 1), (-1, -1), 0.4, BORDER),
            ("VALIGN", (0, 0), (-1, -1), "TOP"),
            ("TOPPADDING", (0, 0), (-1, -1), 5),
            ("BOTTOMPADDING", (0, 0), (-1, -1), 5),
            ("LEFTPADDING", (0, 0), (-1, -1), 4),
        ]
        t.setStyle(TableStyle(st))
        story.append(t)
        story.append(Spacer(1, 4))

    period = f"{start:%d %b} - {now:%d %b %Y}"

    story.append(Paragraph("Pipeline Health & Recovery Report", styles["PA_Doc"]))
    story.append(Paragraph(
        f"Reporting period: {period} (7 days)   |   Generated {now:%d %b %Y, %H:%M} UTC   |   Source: live pipeline records",
        styles["PA_Meta"],
    ))
    story.append(Spacer(1, 6))

    # ---------------- 1. EXECUTIVE SUMMARY
    h1(1, "Executive Summary")

    top_issue = incident_types.most_common(1)[0] if incident_types else None

    p1 = (
        f"As of this report, <b>{healthy} of {len(pipelines)}</b> monitored pipeline stages are operating normally. "
        f"During the reporting period the platform recorded <b>{total:,}</b> incidents, of which "
        f"<b>{recovered:,}</b> were corrected automatically"
        + (f" and <b>{failed:,}</b> could not be verified as successful" if failed else "")
        + "."
    )
    if quality is not None:
        p1 += f" The most recent ingest batch contained {number(usable)} rows, of which {quality:.1f}% were usable."
    text(p1)

    p2 = (
        f"Of the {total:,} incidents, {origins['observed']:,} were observed on live data and "
        f"{origins['simulated']:,} were generated by deliberate failure testing"
        + (f"; {origins['unknown']:,} are legacy records with no recorded origin" if origins['unknown'] else "")
        + ". Because simulated incidents are included, the combined recovery rate "
        + (f"of {recovery_rate:.1f}% " if recovery_rate is not None else "")
        + "describes test performance and should not be read as a production benchmark."
    )
    text(p2)

    metrics([
        ("Healthy stages", f"{healthy}/{len(pipelines)}"),
        ("Rows processed", number(usable)),
        ("Data quality", f"{quality:.1f}%" if quality is not None else "N/A"),
        ("Auto-recoveries", number(recovered)),
    ])

    # ---------------- 2. PIPELINE STATUS
    h1(2, "Pipeline Status")

    stage_order = ["ingest", "transform", "validate"]
    ordered = sorted(
        pipelines,
        key=lambda p_: next((i for i, n in enumerate(stage_order) if n in str(p_.get("dag_id", "")).lower()), 99),
    )

    rows_ = [["Stage", "Status", "Last run (UTC)", "Rows processed"]]
    for stage in ordered:
        last = next((r for r in runs if r.get("dag_id") == stage.get("dag_id")), None)
        ok = str(stage["status"]).lower() == "healthy"
        col = "#087E63" if ok else "#C2284F"
        rows_.append([
            safe(stage["name"]),
            f'<font color="{col}"><b>{safe(labelize(stage["status"]))}</b></font>',
            last["started_at"].strftime("%d %b, %H:%M") if last and last.get("started_at") else "-",
            number(last.get("rows_processed")) if last else "-",
        ])
    grid_table(rows_, [222, 80, 110, 100])

    caption("Table 1. Current status of each pipeline stage and its most recent run.")

    # ---------------- 3. DATA QUALITY
    h1(3, "Data Quality")

    if quality is not None:
        text(
            f"The latest ingest batch processed {number(usable)} usable rows"
            + (f" and set aside {number(quarantined)} that failed validation" if quarantined else " with no rows failing validation")
            + f", giving a usable-data share of {quality:.1f}%."
        )
        story.append(quality_bar(quality))
        caption("Figure 1. Share of rows in the latest ingest batch that passed validation.")
    else:
        text("Quality metrics are unavailable for the latest ingest batch.")

    # ---------------- 4. INCIDENT & RECOVERY ACTIVITY
    story.append(PageBreak())
    h1(4, "Incident and Recovery Activity")

    busiest = max(days, key=lambda d: d[1]) if days else None
    t4 = "The charts below show how many incidents were detected each day and how many of them the system recovered automatically."
    if busiest and busiest[1]:
        t4 += f" Activity peaked on {busiest[0]}, with {busiest[1]:,} incidents detected."
    text(t4)

    story.append(recovery_trend(days))
    caption("Figure 2. Daily incidents detected (purple) and incidents recovered automatically (green), last 7 days, all origins.")

    metrics([
        ("Incident records", number(total)),
        ("Recovered", number(recovered)),
        ("Observed on live data", number(origins["observed"])),
        ("Recovery rate", f"{recovery_rate:.1f}%" if recovery_rate is not None else "N/A"),
    ])

    h1(5, "Incident Types")

    if top_issue:
        text(
            f"{top_issue[0]} was the most common incident category, accounting for {top_issue[1]:,} of {total:,} incidents "
            f"({100 * top_issue[1] / total:.0f}%). The chart shows the full distribution; categories beyond the top five are grouped as Other."
        )
    story.append(incident_donut(distribution_items(incident_types)))
    caption("Figure 3. Incidents by type, reporting period.")

    # ---------------- 6. KEY INSIGHTS
    story.append(PageBreak())
    h1(6, "Key Findings")

    findings = []
    if top_issue:
        findings.append(("Recurring issue.", f"{top_issue[0]} accounts for {100 * top_issue[1] / total:.0f}% of all incidents and is the clearest candidate for a permanent upstream fix."))
    if origins["observed"] or origins["simulated"]:
        findings.append(("Test versus live data.", f"{origins['observed']:,} incidents occurred on live data and {origins['simulated']:,} came from failure testing, so live-data performance is based on a small sample."))
    if recovery_rate is not None:
        findings.append(("Automatic recovery.", f"{recovered:,} of {total:,} incidents ({recovery_rate:.1f}%) were corrected without manual action."))
    if failed:
        findings.append(("Unverified outcomes.", f"{failed:,} recoveries could not be confirmed as successful and remain open for review in the Audit Log."))
    if quality is not None:
        findings.append(("Data reliability.", f"The latest batch delivered {quality:.1f}% usable data across {number(usable)} rows."))
    if not findings:
        findings.append(("Limited history.", "More operating history is required before meaningful findings can be reported."))

    for i, (lead, body) in enumerate(findings, 1):
        text(f"<b>{i}.  {safe(lead)}</b>  {safe(body)}")

    # ---------------- 7. RECOMMENDATIONS
    h1(7, "Business Recommendations")

    recs = []
    if origins["observed"]:
        recs.append(("Prioritise live-data incidents",
                     f"Investigate the {origins['observed']:,} observed incidents first.",
                     "They reflect real upstream behaviour rather than test conditions."))
    if failed:
        recs.append(("Close out unverified recoveries",
                     f"Review the {failed:,} unverified outcomes in the Audit Log and tighten validation for those incident types.",
                     "Unverified fixes leave uncertainty about downstream data."))
    if top_issue:
        recs.append(("Fix the top recurring cause",
                     f"Trace {top_issue[0]} to its source and correct it upstream.",
                     "Removing the most frequent cause reduces incident volume the most."))
    if quality is not None and quality < 100:
        recs.append(("Improve source data quality",
                     f"Check the source fields behind the rejected rows (usable share {quality:.1f}%).",
                     "Higher input quality means fewer corrections downstream."))
    recs.append(("Keep monitoring and reporting",
                 "Continue automated validation and compare this report week over week.",
                 "Trends across periods reveal regressions earlier than a single snapshot."))

    rows_ = [["#", "Recommendation", "Action", "Rationale"]]
    for i, (a_, b_, c_) in enumerate(recs, 1):
        rows_.append([str(i), f"<b>{safe(a_)}</b>", safe(b_), safe(c_)])
    grid_table(rows_, [22, 120, 200, 170])

    doc.build(story, canvasmaker=NumberedCanvas)

    return buffer.getvalue()
