"""Build the data and image assets for the /story page from the processed (gold) tables.

  python scripts/build_story.py

Writes app/static/story/:
  data.json    weekly events per place (the 3D terrain), the protest spikes pinned on it with the
               most-covered story of that week, pipeline figures, actor pairs, world tone by month
  ridges.png   the same terrain drawn as ridgelines (share image and no-WebGL fallback)
  grain.png    a small noise tile laid over the page (film grain)

Everything comes from data/processed (the gold tables copied from HDFS), so the page is rebuilt by
rerunning this after the batch job.
"""
import json
import re
import sys
from pathlib import Path
from urllib.parse import urlparse

import duckdb
import numpy as np
from PIL import Image, ImageDraw, ImageFilter

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))
from gdelt_pulse.reference import countries  # noqa: E402

P = ROOT / "data" / "processed"
OUT = ROOT / "app" / "static" / "story"
ROWS = 40          # places drawn as ridges, by total events
MARKS = 8          # protest spikes pinned on the terrain
PROTEST_WORDS = re.compile(r"protest|demonstrat|riot|march|rally|strike|curfew|unrest|clash|raid", re.I)


def headline(url: str) -> str:
    """Readable words from a news URL's path (GDELT keeps URLs, not titles)."""
    u = urlparse(url)
    parts = [p for p in u.path.split("/") + re.split(r"[&=]", u.query) if p]
    best = max(parts or [""], key=lambda p: len(re.findall(r"[a-zA-Z]{3,}", p)))
    best = re.sub(r"\.(html?|php|aspx?|cms)$", "", best)
    words = [w for w in re.split(r"[-_+]", best) if w and not re.fullmatch(r"[0-9a-f]{6,}|\d+|article|amp", w)]
    text = " ".join(words)[:110].strip()
    return text[:1].upper() + text[1:]


def main() -> None:
    OUT.mkdir(parents=True, exist_ok=True)
    c = duckdb.connect()
    cw = f"'{P / 'country_week.parquet'}'"
    weeks = [str(w) for (w,) in c.sql(f"SELECT DISTINCT week::DATE FROM {cw} WHERE week >= '2024-01-01' ORDER BY 1").fetchall()]
    wi = {w: i for i, w in enumerate(weeks)}
    top = [r[0] for r in c.sql(f"SELECT country FROM {cw} GROUP BY 1 ORDER BY sum(total_events) DESC LIMIT {ROWS}").fetchall()]

    data = c.sql(f"""SELECT country, week::DATE::VARCHAR AS week, total_events, protest_share, protest_base, protest_z, scored
                     FROM {cw} WHERE week >= '2024-01-01' AND country IN ({",".join(f"'{t}'" for t in top)})""").df()
    rows = []
    for code in top:
        d = data[data.country == code]
        ev, pz = [0] * len(weeks), [0.0] * len(weeks)
        for r in d.itertuples():
            ev[wi[r.week]] = int(r.total_events)
            pz[wi[r.week]] = round(float(r.protest_z), 1) if r.scored and r.protest_z == r.protest_z else 0.0
        rows.append({"code": code, "name": countries.name(code), "total": int(d.total_events.sum()), "ev": ev, "pz": pz})

    # Weeks with too few input files (the June 2025 hole) would cut a trench through every ridge:
    # flag them and draw them by interpolation; the page says so.
    world = np.array([sum(r["ev"][k] for r in rows) for k in range(len(weeks))], float)
    gap = [bool(x) for x in world < 0.6 * np.median(world)]
    for r in rows:
        r["h"] = terrain_height(r, gap)

    # the biggest protest week of each place, strongest first, one per place
    spikes = data[data.scored].sort_values("protest_z", ascending=False).drop_duplicates("country").head(MARKS)
    te = f"'{P / 'top_events.parquet'}'"
    marks = []
    for s in spikes.itertuples():
        found = c.sql(f"""SELECT url, mentions, date::VARCHAR FROM {te}
                          WHERE country = $1 AND date >= $2::DATE AND date < $3::DATE + 7
                          ORDER BY ("group" = 'protest') DESC, mentions DESC LIMIT 40""",
                      params=[s.country, s.week, s.week]).fetchall()
        # the most-mentioned story whose URL reads as a protest headline, else the most-mentioned one
        readable = [f for f in found if len(headline(f[0]).split()) >= 5]
        story = next((f for f in readable if PROTEST_WORDS.search(headline(f[0]))), (readable or found or [None])[0])
        marks.append({"code": s.country, "name": countries.name(s.country), "row": top.index(s.country),
                      "week": s.week, "wi": wi[s.week], "z": round(float(s.protest_z), 1),
                      "share": round(float(s.protest_share) * 100, 1), "usual": round(float(s.protest_base) * 100, 1),
                      "events": int(s.total_events), "url": story[0] if story else None,
                      "headline": headline(story[0]) if story else "", "date": story[2] if story else s.week})

    dm = f"'{P / 'dyad_month.parquet'}'"
    dyads = c.sql(f"""SELECT actor1, actor2, sum(events) AS events, sum(conflict) AS conflict,
                             round(sum(sum_goldstein) / sum(events), 2) AS goldstein
                      FROM {dm} WHERE actor1 <> actor2 GROUP BY 1, 2 ORDER BY conflict DESC LIMIT 8""").df()
    cm = f"'{P / 'country_month.parquet'}'"
    tone = c.sql(f"""SELECT month, sum(total_events) AS events, round(sum(sum_tone) / sum(total_events), 3) AS tone
                     FROM {cm} WHERE month >= '2024-01' GROUP BY 1 ORDER BY 1""").df()

    quality = json.loads((P / "quality.json").read_text())
    out = {
        "weeks": weeks, "gap": gap, "rows": rows, "marks": marks,
        "dyads": dyads.to_dict("records"), "tone": tone.to_dict("records"),
        "quality": quality,
        "benchmarks": json.loads((P / "benchmarks.json").read_text()),
        "places": int(c.sql(f"SELECT count(DISTINCT country) FROM '{P / 'country_day.parquet'}'").fetchall()[0][0]),
    }
    (OUT / "data.json").write_text(json.dumps(out, separators=(",", ":")))
    ridges(rows, weeks)
    print(f"gap weeks: {[w for w, g in zip(weeks, gap, strict=True) if g]}")
    grain()
    print(f"wrote {OUT.relative_to(ROOT)}: {len(rows)} places x {len(weeks)} weeks, {len(marks)} marks")
    for m in marks:
        print(f"  {m['name']:<14} {m['week']}  {m['z']:>5}  {m['headline'][:70]}")


def terrain_height(r: dict, gap: list[bool]) -> list[float]:
    """Height of a ridge per week, 0..~1: mostly how unusual protest reporting was (z-score against the
    place's own past), a little of how busy the place was against its own median week."""
    ev = np.array(r["ev"], float)
    pz = np.array(r["pz"], float)
    ok = ~np.array(gap)
    idx = np.arange(len(ev))
    ev = np.interp(idx, idx[ok], ev[ok])
    pz = np.interp(idx, idx[ok], pz[ok])
    vol = (np.clip(np.log2(np.maximum(ev, 1) / np.median(ev[ok])), -1, 1.5) + 1) / 2.5
    spike = np.sqrt(np.clip(pz, 0, 36) / 36)
    return [round(float(x), 3) for x in 0.22 * vol + 0.78 * spike]


def ridges(rows, weeks, w=1600, h=900) -> None:
    """Ridgeline image of the terrain: one line per place, warm where protests were far above usual."""
    s = 2  # draw large, scale down: smooth lines without an antialiasing library
    img = Image.new("RGB", (w * s, h * s), (21, 25, 30))
    d = ImageDraw.Draw(img)
    x0, x1, top, gap = 120 * s, (w - 120) * s, 250 * s, 15 * s
    xs = np.linspace(x0, x1, len(weeks))
    for i, r in enumerate(rows):  # top (far) row first, so each nearer ridge hides the ones behind it
        hgt = np.array(r["h"]) * 150 * s
        base = top + i * gap
        ys = base - hgt
        poly = [(x0, base + 40 * s)] + list(zip(xs, ys, strict=True)) + [(x1, base + 40 * s)]
        d.polygon(poly, fill=(21, 25, 30))
        for k in range(len(xs) - 1):
            hot = max(r["pz"][k], r["pz"][k + 1])
            col = (232, 92, 80) if hot >= 6 else (236, 240, 242) if i < 12 else (150, 160, 168)
            d.line([(xs[k], ys[k]), (xs[k + 1], ys[k + 1])], fill=col, width=int(1.6 * s if hot >= 6 else 1.2 * s))
    img = img.resize((w, h), Image.LANCZOS)
    img.save(OUT / "ridges.png", optimize=True)


def grain(n=192) -> None:
    rng = np.random.default_rng(7)
    a = (rng.random((n, n)) * 255).astype(np.uint8)
    tile = Image.merge("LA", (Image.fromarray(a), Image.fromarray(np.full((n, n), 22, np.uint8))))
    tile.filter(ImageFilter.SMOOTH).save(OUT / "grain.png", optimize=True)


if __name__ == "__main__":
    main()
