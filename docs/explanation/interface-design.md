# Interface design notes

The interface is `app/` (FastAPI + one HTML page, one stylesheet, one script, no framework).
This file records why it looks and behaves the way it does, so later changes can be judged
against the reasons instead of taste.

## What the page is for

One reader question: **where, and when, did the mix of reported events depart from normal?**
Everything on the page either answers that, lets the reader check the answer, or says how far
the answer can be trusted. Anything else was left out.

## The one idea

Everything is quiet except what is unusual. The page is ink on a cool grey paper; the only
colour is the deviation scale (blue = less than usual, grey = usual, red = more than usual).
A reader who has learned that scale in the grid can read every other part of the page: the
small strips in the list, the dots on the line chart, the counterpart table.

## Psychology behind specific choices

| Choice on the page | Principle | Why it is there |
| --- | --- | --- |
| Only unusual weeks are coloured; ordinary weeks are grey | Pre-attentive attributes, isolation (Von Restorff) effect | The eye finds a coloured square among grey ones before any reading happens, so the page does the searching. Colouring everything by raw level would make the big, always-loud places win. |
| Every percentage is shown with the place's usual level ("41%, usually 18%") | Anchoring | A lone number gets judged against whatever the reader last saw. Supplying the right anchor stops a wrong one being used. |
| One control for the whole page (kind of event) and one search box | Hick's law | Decision time grows with the number of choices. The old dashboard had four tabs, a slider, two radios and three dropdowns before any data appeared. |
| The headline is a finding in a sentence, generated from the data | Processing fluency, serial position (primacy) | The first thing read is remembered best, so it is the single largest departure, stated plainly, not a title or a decorative number. |
| Grid for the overview, one place beside it for detail | Shneiderman's mantra (overview, zoom and filter, details on demand); Gestalt common region without boxes | The reader keeps the whole picture in view while inspecting one part of it. Grouping is done with space and alignment, so there are no cards or panels to parse. |
| Weeks with fewer than 200 events are drawn empty, not coloured | Guarding against the law of small numbers | One protest out of one event is "100% protest". People read such numbers as real. The earlier dashboard showed exactly this for India on 31 December 2023. |
| Place names everywhere, codes nowhere | Recognition over recall | GDELT's place codes are FIPS, not ISO (`CH` is China, `RS` is Russia). Showing codes invites confident misreading. |
| Clicking a week lists the articles behind it | Closure, and trust through verifiability | A deviation raises the question "what happened?". Answering it on the spot, with the sources, lets the reader check the number instead of taking it on faith. |
| All data for a view arrives in one small request; interactions redraw in place | Doherty threshold (responses under about 0.4 s feel immediate) | Waiting between question and answer breaks the train of thought that exploration depends on. |
| Limits are the last thing on the page, in plain sentences | Serial position (recency), framing | The last thing read is also remembered. The reader leaves knowing these are reported events, not ground truth. |
| One motion: the grid fills in week by week on first load | Motion as meaning, used once | It shows the direction of time in the grid. Nothing else animates. It is disabled for readers who ask for reduced motion. |

## Visual system

- **Type:** Archivo only, self-hosted, using its width axis. Wide and heavy for the finding and
  place name, normal for reading, slightly condensed for labels and axis text. Tabular figures
  throughout so columns of numbers line up.
- **Colour:** paper `#f2f4f3`, ink `#15202b`, two greys for secondary text, one rule colour.
  Deviation scale: three blues, neutral grey, three reds. The blue/red poles were checked with
  the colour-blindness validator (worst-case separation 23.8, target 8). Dark mode has its own
  chosen steps, where stronger means lighter.
- **Charts:** one y-axis per chart. The share chart and the volume chart are separate because
  they measure different things. Lines are labelled at their ends instead of in a legend box.
  Series text is never coloured; a coloured mark beside it carries identity.
- **Structure:** hairline rules mark the start of a section or a row of a list. There are no
  cards, shadows, gradients, icons or decorative labels.

## What was deliberately left out

- A world map. FIPS-coded countries on a choropleth reward large land area, not large change,
  and small states become invisible. The grid gives every place the same size.
- Raw counts as the default. They track how much news a place gets.
- Per-day view. Daily shares for all but the largest places are noise; weeks are the finest
  grain that holds up.
- The forecasting result as a headline feature. It is a check shown in the back matter until
  a model clearly beats the simple baselines on more than half a year of data.

## Files

| File | Role |
| --- | --- |
| `app/server.py` | Read API over the gold Parquet tables (DuckDB) |
| `app/static/index.html` | Page structure and fixed copy |
| `app/static/style.css` | Tokens and layout |
| `app/static/app.js` | State, fetching, grid and chart drawing |
