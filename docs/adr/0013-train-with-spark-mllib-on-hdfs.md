# ADR-0013: Also train M1 and M2 with Spark MLlib on HDFS; keep LightGBM as the reference

- **Status:** Accepted
- **Date:** 2026-12-09

## Context

M1 and M2 were trained with LightGBM in one Python process. For a big-data course the training
path should also run on the Hadoop stack and leave models in HDFS.

## Considered options

1. **Apache Mahout (MapReduce ML)**: Hadoop-native but no longer developed for MapReduce.
2. **Spark MLlib only**: on-stack, but slower here and slightly less accurate.
3. **Both**: MLlib on HDFS as the scalable path, LightGBM as the accuracy reference.

## Decision

Option 3. `scripts/train_mllib.py`: Spark builds the weekly table from HDFS gold (identical to
the local one: 25,053 rows), the feature panel goes to `/gdelt/ml/panel`, MLlib pipelines
(StringIndexer, Imputer, VectorAssembler, GBT or linear) train from it, predictions go to
`/gdelt/ml/predictions`, final models to `/gdelt/models/`.

## Consequences

**Positive:** same features and test weeks, so the comparison isolates the learner. MLlib GBT
beats all baselines for conflict and cooperation.
**Negative:** about 290 s per task vs 17 s for LightGBM (each boosting round is a Spark job);
Spark trees need imputed gaps and trail LightGBM slightly.

## Links

`src/gdelt_pulse/models/mllib.py`; `docs/results/mllib.md`.
