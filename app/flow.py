"""The 'How it works' step-through: one swipe, end to end, drawn as SVG.

Each step lights up the boxes and arrows it involves; the rest stay faint.
"""

HOT, WARM, COLD = "#E0533A", "#2BA38F", "#5B7FC0"
LANES = [("HOT PATH", "per swipe, ~13 ms", HOT, 40),
         ("WARM PATH", "fraud stream, seconds behind", WARM, 270),
         ("COLD PATH", "medallion, the bank's record", COLD, 500)]
BW, BH = 230, 140
XS = [20, 290, 560, 830, 1100]

BOXES = {
    "swipe":    (0, 0, "Swipe", "switch calls", "authorise()"),
    "lookup":   (0, 1, "Lakebase call 1", "count the tap, read", "profile + features"),
    "rules":    (0, 2, "Rules @champion", "scored", "in-process"),
    "store":    (0, 3, "Lakebase call 2", "store the decision,", "keyed on txn_id"),
    "answer":   (0, 4, "Answer switch", "approve, step-up", "or decline"),
    "ingest":   (1, 0, "Auto Loader", "switch's events,", "dedupe + quality"),
    "features": (1, 1, "Card features", "10 min, 1 h,", "24 h"),
    "rescore":  (1, 2, "Re-score", "as of", "each event"),
    "review":   (1, 3, "Review queue", "approved, but the", "stored score disagrees"),
    "upsert":   (1, 4, "Upsert to Lakebase", "features + risk score", "for the next swipe"),
    "bronze":   (2, 0, "Bronze", "every event,", "as it arrived"),
    "silver":   (2, 1, "Silver", "one clean copy", "per transaction"),
    "quar":     (2, 2, "Quarantine", "failed rows,", "with the reason"),
    "gold":     (2, 3, "Gold", "catch rate,", "genuine impact"),
}

STEPS = [
    ("A swipe arrives", "The card network's switch calls authorise() before it answers the terminal.",
     ["swipe"], []),
    ("Count the tap, read the card", "One Lakebase call counts the tap atomically and reads the profile and features (~6 ms).",
     ["swipe", "lookup"], [("swipe", "lookup")]),
    ("Score in-process", "The rules model, registered as @champion, scores in about 0.6 ms.",
     ["lookup", "rules"], [("lookup", "rules")]),
    ("Decide before authorisation", "A second call stores the decision, then it goes back: 12.9 ms p50, 15.5 ms p95.",
     ["rules", "store", "answer"], [("rules", "store"), ("store", "answer")]),
    ("The switch publishes the event", "What happened goes to the stream; both jobs read it independently.",
     ["answer", "ingest", "bronze"], [("answer", "ingest"), ("answer", "bronze")]),
    ("Features and re-score", "Each event is re-scored with features exactly as of that event.",
     ["ingest", "features", "rescore", "review"], [("ingest", "features"), ("features", "rescore"), ("rescore", "review")]),
    ("Ready for the next swipe", "Fresh features and the card's risk score go back to Lakebase.",
     ["review", "upsert", "lookup"], [("review", "upsert"), ("upsert", "lookup")]),
    ("The bank's record", "Bronze keeps everything, silver one clean copy, quarantine the failures with a reason.",
     ["bronze", "silver", "quar", "gold"], [("bronze", "silver"), ("silver", "quar"), ("quar", "gold")]),
    ("Three paths, one Lakebase", "Lakebase holds the current state per card; Delta holds the history.",
     list(BOXES), []),
]


def _rect(key):
    lane, col, *_ = BOXES[key]
    y = LANES[lane][3] + 34
    return XS[col], y, XS[col] + BW, y + BH


def _color(key):
    return LANES[BOXES[key][0]][2]


def _arrow(a, b, color):
    ax0, ay0, ax1, ay1 = _rect(a)
    bx0, by0, bx1, by1 = _rect(b)
    if (a, b) == ("upsert", "lookup"):           # loop back up to the hot lane
        x = (bx0 + bx1) // 2 + 50
        y = ay0 - 40
        pts = [((ax0 + ax1) // 2, ay0), ((ax0 + ax1) // 2, y), (x, y), (x, by1 + 4)]
    elif ay0 == by0:                              # same lane, left to right
        pts = [(ax1, (ay0 + ay1) // 2), (bx0 - 4, (by0 + by1) // 2)]
    elif b == "ingest":
        x0, x1 = (ax0 + ax1) // 2, bx1 - 30
        pts = [(x0, ay1), (x0, ay1 + 26), (x1, ay1 + 26), (x1, by0 - 4)]
    else:                                         # answer -> bronze: down the right edge
        x0, x1 = (ax0 + ax1) // 2, bx1 - 30
        pts = [(x0, ay1), (x0, ay1 + 26), (1350, ay1 + 26), (1350, by0 - 30), (x1, by0 - 30), (x1, by0 - 4)]
    path = " ".join(f"{x},{y}" for x, y in pts)
    return (f'<polyline points="{path}" fill="none" stroke="{color}" stroke-width="4" '
            f'marker-end="url(#head-{color[1:]})"/>')


def flow_svg(step: int) -> str:
    _, _, lit, links = STEPS[step]
    parts = ['<svg viewBox="0 0 1370 720" xmlns="http://www.w3.org/2000/svg" '
             'style="width:100%;height:auto;font-family:Inter,Arial,sans-serif">', "<defs>"]
    for c in (HOT, WARM, COLD):
        parts.append(f'<marker id="head-{c[1:]}" markerUnits="userSpaceOnUse" markerWidth="16" markerHeight="16" '
                     f'refX="12" refY="8" orient="auto"><path d="M0,0 L16,8 L0,16 Z" fill="{c}"/></marker>')
    parts.append("</defs>")
    for head, sub, color, y in LANES:
        parts.append(f'<text x="20" y="{y + 22}" fill="{color}" font-size="17" font-weight="700">{head}</text>'
                     f'<text x="250" y="{y + 22}" fill="{color}" font-size="16">{sub}</text>')
    for a, b in links:
        parts.append(_arrow(a, b, WARM if (a, b) == ("upsert", "lookup") else _color(b)))
    for key, (lane, col, title, line1, line2) in BOXES.items():
        x0, y0, x1, y1 = _rect(key)
        on = key in lit
        color = _color(key)
        parts.append(f'<rect x="{x0}" y="{y0}" width="{BW}" height="{BH}" rx="14" '
                     f'fill="{"#FFFFFF" if on else "#1E2531"}" stroke="{color if on else "#3A4352"}" '
                     f'stroke-width="{4 if on else 1.5}"/>')
        ink, sub = ("#131B27", "#566275") if on else ("#AEB6C2", "#7F8A9B")
        cx = (x0 + x1) // 2
        parts.append(f'<text x="{cx}" y="{y0 + 46}" text-anchor="middle" fill="{ink}" font-size="20" '
                     f'font-weight="600">{title}</text>'
                     f'<text x="{cx}" y="{y0 + 84}" text-anchor="middle" fill="{sub}" font-size="16">{line1}</text>'
                     f'<text x="{cx}" y="{y0 + 106}" text-anchor="middle" fill="{sub}" font-size="16">{line2}</text>')
    parts.append("</svg>")
    return "".join(parts)
