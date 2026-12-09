# Proposal: where Civilization Pulse can go next

Written 11 November 2026 for your review. Nothing in this file has been built or trained
unless it says so. What *has* been built and run is in `README.md` and `docs/results/benchmarks.md`.

Read section 1 for the short version. Sections 2 to 4 are the detail behind it, and section 5
lists the decisions that are yours.

## 1. Recommendation

1. **Grow the slice from six months to several years before training anything.** Every model
   below is limited by having 26 weeks per place. Ten years is about 30 GB zipped and roughly
   450 to 500 million rows (extrapolated from the measured half-year, see section 2.1). The
   pipeline does not need to change; the machine does.
2. **Train two small models first (M1 and M2 below).** They run on a laptop CPU, answer the
   course's "model versus baseline" requirement properly, and tell you whether the bigger
   models are worth their cost.
3. **Build one new application on top of what exists: the weekly briefing (A1).** It reuses
   the anomaly table and the article links, and it is the feature that makes the project
   useful to someone outside the course.
4. **Treat the large models (M3 to M6) as optional.** Each needs a GPU or paid API calls.
   None should start before M1 shows there is signal to find.

## 2. Engineering work that is not a model

### 2.1 Scale the data

| Slice | Daily files | Zipped | Rows (approx.) | Where it can run |
| --- | --- | --- | --- | --- |
| Now: Jan to Jun 2024 | 182 | 1.5 GB | 23,395,578 (measured) | This laptop (4 cores, 7 GB): about 11 minutes for the Spark job |
| 2 years | 730 | about 6 GB | about 95 million | This laptop, overnight, if nothing else is running |
| 10 years (2015 to 2024) | 3,650 | about 30 GB | about 470 million | A 16 to 32 GB machine, or a small cloud cluster |

The 2 and 10 year figures are extrapolations from the measured half-year, not measurements.

One measured result argues for this more than anything else: on this one laptop, MapReduce,
Spark and single-core pandas all take about 90 seconds for the same count
(`docs/results/benchmarks.md`). At 9 GB of text on one machine there is no speed-up to show. The
report currently has no evidence that the distributed engines scale, only that they agree.
The work items are a `--start/--end` range on the downloader (it already resumes and retries),
and a scaling experiment (1, 3, 6, 12, 24 months; 1, 2, 4 cores) so the report can show how
runtime grows with input, which the course asks for and the current benchmark table only
half answers.

### 2.2 Make the stream real

The Kafka step replays historical days. GDELT 2.0 publishes a new file every 15 minutes at
`http://data.gdeltproject.org/gdeltv2/lastupdate.txt`. A small poller that pushes each new
file to the same topic would turn the replay into a live feed with no change to the stream
job. This needs a machine that stays on.

### 2.3 Correctness and quality

- **Deduplicate in MapReduce.** The mapper does not remove repeated event IDs; the Spark job
  does. They agree exactly on this slice (5,858 keys, 0 differ) only because it happens to
  contain no repeated IDs. A proper fix is a two-stage MapReduce job (stage 1 keys by event ID).
- **Near-duplicate events.** GDELT often codes the same real-world event several times from
  different articles with different IDs. Collapsing by (date, actors, event code, place) would
  remove some of this. It changes every number, so it is a decision, not a bug fix.
- **Validate against ground truth.** ACLED publishes hand-coded conflict and protest events.
  Comparing weekly country counts would show where GDELT's reported events track reality and
  where they track media attention. ACLED needs a free account and has licence terms.
- **Tests in CI and version control.** The project is not a git repository. `git init`, a
  first commit, and a GitHub Actions job running `pytest` would take ten minutes.

### 2.4 Infrastructure

The stack now runs from tarballs without Docker (`scripts/stack.sh`), single node, with
MapReduce in local-runner mode (no YARN). For the report, a genuine multi-node run matters
more than more features: either the Docker Compose file (still untested), or three small
cloud VMs for an afternoon. HDFS replication and task re-execution cannot be demonstrated on
one node.

## 3. New applications

Ordered by how much they reuse what already exists.

| | Application | What the user gets | What it needs beyond today |
| --- | --- | --- | --- |
| A1 | **Weekly briefing** | Every Monday, a one-page summary: the ten most unusual weeks, each with its sources and one paragraph of explanation. | A scheduler, an email or static-page output, and M5 (or hand-written templates) for the paragraph. |
| A2 | **Watchlist and alerts** | Pick places; get a message when a week departs from usual by more than a chosen amount. | The live feed (2.2), a small table of subscriptions, a webhook or email sender. |
| A3 | **Relations tracker** | For any two countries, the history of how they treat each other (the Goldstein score of their interactions), with turning points marked. | The dyad table exists. Needs its own page and more than six months of history to show turning points. |
| A4 | **Event study** | Pick a date and place (an election, a coup, a disaster); see reported conflict, protest and tone for the weeks before and after, against comparable places. | A matching rule for "comparable places", and care in wording: this shows association, not effect. |
| A5 | **Attention atlas** | Which crises the world's press covers and which it ignores: reported volume set against population, or against ACLED's counts. | World Bank population (already in the original plan) and ACLED (2.3). |
| A6 | **Risk feed for organisations** | A per-country weekly score for travel, supply-chain or field-safety teams, delivered as an API. | M1 for the score, an API key system, and a clear statement of what the score is not. |
| A7 | **Teaching tool** | "This week in the world" for international-relations or journalism classes: a place, its sources, and the question "is this real or is it coverage?" | Mostly copy and a guided mode on the existing interface. |

My recommendation is A1 first, then A3. A2 and A6 depend on the live feed and on a model
worth trusting. A4 and A5 are the most interesting analytically and the easiest to get wrong.

## 4. Model training (proposed, not run)

A small ridge regression on four weekly lags was run as a method check; its result is in the
interface and in `data/processed/forecast_eval.json`. It beat "same as last week" slightly
and beat the four-week average only for cooperation (3.70 against 3.83 percentage points);
for protest the four-week average was best. It is not one of the proposals below.

### Shared evaluation rules (apply to every model)

- **Target.** Either next week's share of conflict / protest for a place (regression), or
  "next week is unusual" (classification; unusual = robust z-score above 3, the same score the
  interface uses).
- **Split.** By time only, rolling origin: fit on everything before week *t*, predict week
  *t*+1, move forward. No random splits, since neighbouring weeks leak into each other.
- **Baselines every model must beat.** Same as last week; mean of the last four weeks; the
  place's own median. If a model does not beat all three, it is reported as not useful.
- **Metrics.** Mean absolute error in percentage points for regression. For the unusual-week
  classifier, precision and recall at a fixed alert budget (for example 10 alerts a week),
  since unusual weeks are rare and accuracy would be meaningless.
- **Features may only look backwards.** World Bank indicators use the previous year's value.

### The models

| | Model | Question it answers | Data needed | Compute | Main risk |
| --- | --- | --- | --- | --- | --- |
| M1 | **Gradient-boosted trees** (LightGBM) on a country-week panel: lags, rolling means, volume, neighbours' recent levels, month of year | Does anything beat "same as last week"? Which features carry signal? | 2+ years of the existing gold tables | Laptop CPU, minutes | Low. This is the honest first model. |
| M2 | **Hierarchical Bayesian model** (PyMC): each place's level and volatility drawn from a shared distribution | A principled usual level and uncertainty band for small places, replacing the 200-event cutoff | Existing gold tables | Laptop CPU, tens of minutes to a few hours | Sampling can be slow or fail to converge with 200+ places; start with 50. |
| M3 | **Global neural forecaster** (PatchTST or Temporal Fusion Transformer, via `neuralforecast` or `pytorch-forecasting`) trained across all places at once | Do long-range patterns shared across countries improve on M1? | 5+ years, daily or weekly | One GPU (a free Colab T4 is enough), 2 to 6 hours including tuning | Medium. On noisy weekly panels these often fail to beat boosted trees. Only worth it if M1 shows signal. |
| M4 | **Temporal knowledge-graph model** (RE-NET or TGN) on who-does-what-to-whom triples | Predict which pairs of countries will interact next and how. GDELT is a standard benchmark for this, so results can be compared with published numbers. | Event-level silver table, multi-year; about 100 million+ triples | One GPU with 16 GB+, about a day; data preparation is the larger job | High. Research-grade; easy to spend weeks reproducing a paper. |
| M5 | **Language-model summaries of unusual weeks** (no training: retrieval plus an LLM API call) | "What happened in Iran in the week of 8 April?" in two sentences, citing the articles | Fetch the top source URLs for each anomaly; many will be dead or paywalled | API cost only. About 10 anomalies a week at a few thousand tokens each is well under a dollar a week | Medium. The model must be restricted to the fetched text and must say when sources could not be read. Some sites forbid scraping. |
| M6 | **Event-coding checker**: fine-tune a small multilingual encoder to judge whether an article really describes the coded event type | How much of the "conflict" count is miscoded? | Article text for a labelled sample; labels from ACLED matches or hand labelling of about 2,000 items | One GPU, a few hours; the labelling is the real cost | High. Needs labelled data that does not exist yet. |

### Suggested order and exit points

1. Extend the data to at least 2 years (2.1). Without this, stop here.
2. M1. If it does not beat the baselines, the finding is "weekly event shares are not
   forecastable from their own history at this grain", which is a legitimate result to
   report, and M3 and M4 should be dropped.
3. M2, in parallel. It improves the interface whether or not forecasting works.
4. M5, if you want the briefing (A1) to explain itself.
5. M3 only if M1 works and a GPU is available. M4 and M6 only as a stretch goal or a
   follow-on project.

## 5. Decisions that are yours

| Decision | Options | What I would pick, and why |
| --- | --- | --- |
| Final date span | Keep 6 months / 2 years / 10 years | 2 years: runs on this laptop, gives 104 weeks per place, enough for M1 and M2. |
| Which interface is the deliverable | New `app/` only / keep Streamlit too | New `app/` as the deliverable. The Streamlit dashboard still runs but shows per-day shares with no small-sample guard. |
| Near-duplicate collapsing (2.3) | Leave as is / collapse | Leave as is for the course, state it as a limitation. It changes every figure in the report. |
| Multi-node evidence | Docker Compose / cloud VMs / state the limit | Depends on whether your examiner expects a cluster. Ask. |
| Models to train | None / M1+M2 / more | M1 + M2. |
| Paid API use for M5 | Yes / no | Your call; cost is small but it is not zero and it sends article text to a third party. |
| Rubric, deadline, team size | Still open in `docs/project/decision-log.md` | These decide everything above. |
