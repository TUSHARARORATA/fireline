"""Build the pitch deck (docs/FireLine-Pitch.pptx) from the real run and the screenshots.

    uv run --with python-pptx python scripts/make-deck.py

Every result on the slides is read from docs/data/results.json, so the deck cannot drift from the dashboard.
Images come from docs/img/ (scripts/make-media.mjs).
"""
import json
import re
from pathlib import Path

from pptx import Presentation
from pptx.dml.color import RGBColor
from pptx.enum.shapes import MSO_SHAPE
from pptx.enum.text import PP_ALIGN
from pptx.opc.constants import RELATIONSHIP_TYPE as RT
from pptx.util import Inches, Pt

ROOT = Path(__file__).resolve().parent.parent
IMG = ROOT / "docs" / "img"
OUT = ROOT / "docs" / "FireLine-Pitch.pptx"
R = json.loads((ROOT / "docs" / "data" / "results.json").read_text())
REPO = "github.com/TUSHARARORATA/fireline"
DASH = "tushararorata.github.io/fireline"
VIDEO = "youtu.be/B5TFa9mHZWA"

BG = RGBColor(15, 20, 25)
CARD = RGBColor(24, 32, 41)
LINE = RGBColor(44, 58, 71)
WHITE = RGBColor(238, 242, 245)
MUTED = RGBColor(180, 192, 203)
ORANGE = RGBColor(255, 138, 61)
RED = RGBColor(255, 92, 92)
AMBER = RGBColor(255, 181, 71)
GREEN = RGBColor(79, 209, 139)
BLUE = RGBColor(140, 200, 255)
FONT = "Arial"


def n(v):
    return f"{v:,}"


prs = Presentation()
prs.slide_width, prs.slide_height = Inches(13.333), Inches(7.5)
BLANK = prs.slide_layouts[6]


def slide():
    s = prs.slides.add_slide(BLANK)
    s.background.fill.solid()
    s.background.fill.fore_color.rgb = BG
    return s


def text(s, x, y, w, h, value, size=20, color=WHITE, bold=False, align=PP_ALIGN.LEFT):
    frame = s.shapes.add_textbox(Inches(x), Inches(y), Inches(w), Inches(h)).text_frame
    frame.word_wrap = True
    for i, line in enumerate(value.split("\n")):
        p = frame.paragraphs[0] if i == 0 else frame.add_paragraph()
        p.alignment = align
        run = p.add_run()
        run.text = line
        run.font.size, run.font.bold, run.font.name = Pt(size), bold, FONT
        run.font.color.rgb = color


def links(s, x, y, w, h, rows, size=20):
    frame = s.shapes.add_textbox(Inches(x), Inches(y), Inches(w), Inches(h)).text_frame
    frame.word_wrap = True
    for i, (label, shown, address) in enumerate(rows):
        p = frame.paragraphs[0] if i == 0 else frame.add_paragraph()
        for part, url in ((label, None), (shown, address)):
            run = p.add_run()
            run.text = part
            run.font.size, run.font.name = Pt(size), FONT
            run.font.color.rgb = BLUE if url else MUTED
            if url:
                run.hyperlink.address = url
                run.font.underline = True


def card(s, x, y, w, h, title, body, title_color=ORANGE, title_size=22):
    shape = s.shapes.add_shape(MSO_SHAPE.ROUNDED_RECTANGLE, Inches(x), Inches(y), Inches(w), Inches(h))
    shape.fill.solid()
    shape.fill.fore_color.rgb = CARD
    shape.line.color.rgb = LINE
    text(s, x + 0.25, y + 0.18, w - 0.5, 0.7, title, title_size, title_color, True)
    text(s, x + 0.25, y + 0.95, w - 0.5, h - 1.05, body, 15, MUTED)


def heading(s, value, sub=None):
    text(s, 0.7, 0.4, 12, 0.9, value, 34, WHITE, True)
    if sub:
        text(s, 0.7, 1.15, 12, 0.6, sub, 17, MUTED)


a, f, inp = R["agent"], R["flink"], R["inputs"]
t = R["timing_check_vic"]

# 1. Title
s = slide()
text(s, 0.9, 1.7, 11, 1.4, "FireLine", 80, WHITE, True)
text(s, 0.9, 3.1, 11.5, 0.8, "Bushfire risk to every substation, in real time", 30, ORANGE)
text(s, 0.9, 4.1, 11.5, 1.4,
     f"NASA satellite hotspots, live wind and official fire incidents, joined to {n(inp['substations_watched'])} substations\n"
     "in NSW and Victoria by Confluent Flink. A Streaming Agent says what the control room should do; a person decides.", 20, MUTED)
text(s, 0.9, 6.2, 11.5, 0.5, f"Live dashboard: {DASH}    ·    Confluent Streamhouse Builders Day 2026", 16, GREEN)

# 2. Problem
s = slide()
heading(s, "Power lines start the deadliest bushfires", "On the hottest, driest, windiest days. Primary sources, linked in the README")
card(s, 0.7, 1.9, 3.85, 2.45, "5 of 11", "major fires on Black Saturday (7 Feb 2009) were caused by failed electricity assets. Kilmore East alone killed 119 people.", RED)
card(s, 4.75, 1.9, 3.85, 2.45, "A$494.7M", "Kilmore East class action settlement (Supreme Court of Victoria, 23 Dec 2014); AusNet paid A$378.6M.", RED)
card(s, 8.8, 1.9, 3.85, 2.45, "US$13.5B", "PG&E settlement for three California fire events, including the Camp Fire (85 deaths), started by a PG&E tower.", RED)
text(s, 0.7, 4.7, 12, 2.0,
     "On a high fire-danger day a network control room must decide, asset by asset: switch off, send a patrol, or keep watching.\n"
     "The signals exist (satellites, weather, fire agencies) but they arrive in different places, and nobody joins them to the network's own assets.",
     19, WHITE)
text(s, 0.7, 6.65, 12, 0.5, "Sources: 2009 Victorian Bushfires Royal Commission Final Report Vol 2 ch 4; AusNet ASX release 23 Dec 2014; Butte County DA Camp Fire report; Fire Victim Trust.", 12, MUTED)

# 3. What it does
s = slide()
heading(s, "What FireLine does", "Four real feeds in, one decision per substation out")
steps = [
    ("1. Ingest", "NASA FIRMS hotspots, 2,821 OpenStreetMap substations, Open-Meteo weather through a managed HTTP Source connector, NSW RFS + VIC Emergency incidents."),
    ("2. Flink", "6-hour windows per 2 km heat site, 7-day heat memory, temporal join to the wind, grid join to substations within 10 km, upwind test, rule score."),
    ("3. Agent", "Streaming Agent on Claude hosted in Confluent checks official incidents and past operator decisions through the Real-Time Context Engine."),
    ("4. Decide", "Lightning Tables serve the dashboard. The operator confirms or dismisses; the decision goes back into Kafka for the agent's next run."),
]
for i, (tt, b) in enumerate(steps):
    card(s, 0.7 + i * 3.05, 2.0, 2.85, 4.1, tt, b, [BLUE, ORANGE, AMBER, GREEN][i])

# 4. Architecture
s = slide()
heading(s, "Built on Confluent Cloud")
s.shapes.add_picture(str(IMG / "architecture.jpg"), Inches(0.5), Inches(1.4), width=Inches(12.3))

# 5. Dashboard
s = slide()
heading(s, "The control-room view", f"Live from Lightning Tables; a read-only copy of the real run at {DASH}")
s.shapes.add_picture(str(IMG / "dashboard.jpg"), Inches(1.6), Inches(1.75), height=Inches(5.5))

# 6. Results
s = slide()
heading(s, "Results on real data", f"Hotspots {inp['hotspot_period_utc'][0][:10]} to {inp['hotspot_period_utc'][1][:10]}, read from docs/data/results.json")
card(s, 0.7, 1.9, 3.85, 2.2, n(f["substation_windows_scored"]), f"substation windows scored by Flink ({n(inp['hotspots_7d'])} hotspots, {n(f['substations_with_heat_within_10km'])} substations)", BLUE)
card(s, 4.75, 1.9, 3.85, 2.2, n(f["windows_recognised_as_industrial_heat"]), f"windows recognised as industrial heat ({round(100 * f['industrial_share'])}%), never shown as fires", GREEN)
card(s, 8.8, 1.9, 3.85, 2.2, n(a["recommendations"]), f"agent recommendations: {a['by_action'].get('ISOLATE REVIEW', 0)} isolate reviews, {a['by_action'].get('SEND PATROL', 0)} patrols, {a['by_action'].get('WATCH', 0)} watch", AMBER)
fb = R["feedback_loop"]
card(s, 0.7, 4.35, 5.9, 2.5, f"Patrols {fb['patrols_before']} → {fb['patrols_after']}",
     f"After the control room dismissed {fb['substations']} substations beside the Port Kembla steelworks, the agent re-ran on a later window. "
     f"All {fb['cite_the_decision']} answers cited the operator's decision; those with many hotspots upwind kept a patrol.", ORANGE)
card(s, 6.8, 4.35, 5.9, 2.5, "Measured, not assumed",
     f"Victoria: of {t['fires_checked']} fires reported in the period, {t['fires_with_a_hotspot']} had a satellite hotspot within 3 km; "
     f"the agency was first in {t['agency_first']}. FireLine's value is joining every signal to the assets, not beating the fire service.", BLUE)

# 7. Limits and next
s = slide()
heading(s, "Honest limits and what is next")
card(s, 0.7, 1.6, 5.9, 4.9, "Limits we state openly",
     "• Substations only, from OpenStreetMap; lines and poles are next.\n\n• Satellites pass a few times a day and miss small or cloud-covered fires.\n\n"
     "• Wind per 50 km cell; distance from the centre of each 2 km heat site.\n\n"
     "• The heat memory needs 3-4 days to learn a plant; until then some steelworks heat reaches the patrol list.\n\n"
     "• Advice only: the operator decides, FireLine switches nothing.", RED)
card(s, 6.8, 1.6, 5.9, 4.9, "Next",
     "• Line corridors from the network's own GIS, and its outage and switching systems.\n\n• Himawari geostationary hotspots every 10 minutes.\n\n"
     "• Fire Danger Rating and Total Fire Ban days as inputs.\n\n• Tableflow audit trail of every recommendation and decision.\n\n"
     "• Pilot with a distribution network in NSW or Victoria.", GREEN)

# 8. Links
s = slide()
text(s, 0.9, 1.8, 11, 1.2, "FireLine", 64, WHITE, True)
text(s, 0.9, 3.0, 11.5, 0.7, "Every fire signal, joined to every substation, with a reason.", 26, ORANGE)
links(s, 0.9, 3.9, 11.5, 1.8, [
    ("Live dashboard: ", DASH, "https://" + DASH),
    ("Demo video: ", VIDEO, "https://" + VIDEO),
    ("Code: ", REPO, "https://" + REPO),
])
text(s, 0.9, 5.8, 11.5, 1.0, "Tushar Arora · Thank you.", 18, MUTED)

theme = prs.slide_master.part.part_related_by(RT.THEME)
theme._blob = re.sub(rb"(<a:(?:hlink|folHlink)>\s*<a:srgbClr val=\")[0-9A-Fa-f]{6}", rb"\g<1>8CC8FF", theme.blob)
prs.save(OUT)
print(f"Deck written: {OUT.relative_to(ROOT)} ({len(prs.slides)} slides)")
