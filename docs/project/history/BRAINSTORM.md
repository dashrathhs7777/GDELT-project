# Big Data Analytics project brainstorm: AI Civilization Simulator

Status: **revised discussion draft** (29 September 2026). The course requires a substantial **real-world dataset**. Synthetic records will not be used to satisfy that requirement.

## Recommendation

**Working title:** Civilization Pulse — big-data analysis of how cooperation and conflict patterns change over time, with a scenario explorer.

**Problem statement:** Can patterns in real social, political, and environmental data help us understand how societies change under stress, and show plausible near-term trajectories? Build an interactive system that analyzes a large archive of real events, learns patterns across countries and time, and lets a user explore the resulting trajectories.

**Manager pitch:** Analyze real event records to discover when and where patterns of protest, conflict, and cooperation change. The app lets a user inspect the historical evidence, then explores possible next-month patterns using a model evaluated against later real observations.

The visualization is a **simulation or scenario explorer**. It is not a claim that the model predicts the future with certainty or that a slider reveals the causal effect of a government policy.

## Real data at the center

| Role | Source | Use |
| --- | --- | --- |
| Primary large dataset | [GDELT Event Database](https://gdeltproject.org/data.html) | Real news-derived, geolocated records of protest, conflict, cooperation, and other events. Process raw archives with Spark. |
| Context | [World Bank Indicators API](https://datahelpdesk.worldbank.org/knowledgebase/articles/889392) | Population and economic context at country and year level. |
| Optional extension | [NASA POWER daily data](https://power.larc.nasa.gov/docs/services/api/temporal/daily/) | Weather stress features if the schedule and country coverage allow sound joins. |

GDELT is genuinely large: its official data page describes a large event archive, daily downloadable files for version 1, and 15-minute updates for version 2. We will choose a specific date span and geography after a small access test, then report the **actual** record count and file size. We will not advertise a made-up count. GDELT is a measure of *reported* events; coverage, translation, and coding errors limit interpretation.

## Big Data Analytics work

1. Download a defined slice of the real GDELT event archive and preserve source dates and provenance.
2. Use PySpark to parse, clean, deduplicate, and classify events by country, month, and event type.
3. Normalize category counts by overall news/event volume so changing media coverage does not masquerade as social change.
4. Join country-month event features with prior-year World Bank indicators; use lagged values to avoid future data leakage.
5. Produce maps, timelines, trends, correlations, and a reproducible data-quality report.

This pipeline, its genuine input volume, and its measured processing results are the BDA contribution. Generated scenario outputs may be displayed, but they are **not** counted as the project's real dataset.

## Does this genuinely qualify as BDA?

**Conditional yes.** Having GDELT in a source list or putting Spark in the technology list is insufficient. The project must actually ingest a substantial raw slice of real event records and present analytical findings derived from those records.

Required evidence in the final submission:

- A documented raw-data slice with real row count, compressed and processed sizes, date span, and download method.
- A repeatable Spark pipeline that reads event-level records and performs distributed cleaning, temporal grouping, and country/event-type analysis. Do not download only pre-aggregated chart data.
- At least three substantive findings, such as shifts in protest frequency, changes in cooperation/conflict mix, and cross-country or cross-period differences, with attention to news-volume bias.
- One meaningful model or statistical analysis with a time-based holdout and comparison to a simple baseline.
- A measured processing demonstration: runtime, partitions, output size, and what happens as the real input slice grows.
- Sources, limitations, and reproducibility instructions in the report.

**Failure case:** If the submission is mainly a Streamlit animation plus a model trained on a small exported table, it should be called an AI/data-visualization project, not a strong BDA project. The scenario explorer should be a secondary presentation layer; the large-scale analysis must stand alone.

## AI and simulator work

- Train a transparent model to estimate next-month event category levels or the risk of a sharp increase in reported unrest. Compare it with simple historical baselines.
- Use chronological train/test splits: past years for training, later years for testing. Evaluate multiple countries, including periods the model did not see.
- The interactive simulator starts from an observed historical month and rolls the learned model forward. It can compare alternative stress inputs within an empirically observed range, labeled as exploratory associations.
- Show confidence or error bands and actual historical outcomes for backtests.

**First demo scope:** a manageable group of countries (for example, South Asia) in the interface, while training on a broader set if data quality permits. Start with social event categories and economic context. Add climate only after the first pipeline works.

## Student-sized version

The full concept above is too large for an ordinary college project if it attempts the data pipeline, multiple datasets, machine learning, real-time ingestion, and a full simulation at once. The defensible minimum version is:

1. **One primary real dataset:** GDELT event files. Start with a short pilot download; choose a final fixed date span after measuring size and processing time. Use the simpler daily archive if the 15-minute archive is too operationally heavy.
2. **One clear question:** How did reported protest, conflict, and cooperation patterns change across countries and months?
3. **One Spark pipeline:** Parse raw records, keep documented fields, check quality, classify three event groups, and aggregate by country-month. Record the real row count and runtime.
4. **One dashboard:** Historical map or country selector plus three trend charts and a short findings panel.
5. **One optional AI result:** A simple next-month baseline versus model comparison, only after the real-data analysis works. A scenario slider is a further extension.

If the AI result is omitted, present the project as **Global Event Analytics**. Keep “AI Civilization Simulator” as a future extension rather than claiming an AI feature that is not built.

**Do not put in the first version:** live ingestion, Kafka, 3D world maps, household agents, government policy claims, climate joins, chatbots, war/technology mechanics, or deployment. These are separate projects or later extensions.

**Schedule assumption:** With roughly 3–4 students and 4–6 weeks, this minimum version is a plausible target if the pilot data load succeeds. This is an estimate, not a guarantee; team skills, hardware, and rubric can change the scope. If the course requires multiple data sources or a particular tool, adapt after seeing the rubric.

## Success criteria

- Millions of **real** source records processed, with verified count and size, if the chosen slice supports it.
- A repeatable Spark pipeline and documented filters, missing values, and join coverage.
- A useful historical dashboard and a model evaluated on later years, against a baseline.
- Clear distinction among observations, model projections, and limitations.

## Why this beats the earlier resource-only idea for this course

The first draft depended on millions of simulated household events. Your course would reasonably reject those as the main dataset. This version makes the real GDELT archive the main analytical object. The simulator becomes the memorable interface and AI application built on top of that analysis.

## Decisions before implementation

1. Confirm whether the course rubric requires a particular technology (Hadoop, Spark, Kafka, machine learning, dashboard, etc.).
2. Share deadline, team size, and available computing resources; these decide the realistic archive slice.
3. Decide whether the presentation should emphasize societal events (recommended) or climate and resource stress. The latter can use [NOAA GHCN Daily observations](https://www.ncei.noaa.gov/access/metadata/landing-page/bin/iso?id=gov.noaa.ncdc%3AC00861) as its large real dataset, but changes the story and data pipeline.

## Sources

- [GDELT data access and documentation](https://gdeltproject.org/data.html)
- [GDELT 2.0 event codebook](https://data.gdeltproject.org/documentation/GDELT-Event_Codebook-V2.0.pdf)
- [GDELT discussion of media coverage limitations](https://blog.gdeltproject.org/irin-news-the-nepal-earthquake-at-three-months-media-fatigue-and-bias/)
- [World Bank Indicators API](https://datahelpdesk.worldbank.org/knowledgebase/articles/889392)
- [NASA POWER daily API](https://power.larc.nasa.gov/docs/services/api/temporal/daily/)
- [NOAA GHCN Daily dataset](https://www.ncei.noaa.gov/access/metadata/landing-page/bin/iso?id=gov.noaa.ncdc%3AC00861)
