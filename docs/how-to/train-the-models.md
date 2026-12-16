# How to train and evaluate the models

Prerequisite: `data/processed/country_week.parquet` exists (`python scripts/build_analytics.py`).
Why the evaluation works this way: `../adr/0011-rolling-origin-evaluation-and-baselines.md`.

## LightGBM (fast, the accuracy reference)

```bash
python scripts/train_m1.py        # next week's share; about 17 s  -> docs/results/m1_model.md
python scripts/train_m2.py        # spike early warning; about 1 min -> docs/results/m2_warning.md
python scripts/forward_test_2026.py   # needs data/extension_2026 -> docs/results/forward_test_2026.md
```

## Spark MLlib on HDFS (the scalable path)

```bash
source scripts/stack.sh env && scripts/stack.sh hdfs-start
python scripts/train_mllib.py --refit-every 5     # about 10 min; --refit-every 1 for weekly refits (about 50 min)
python scripts/train_mllib.py --task m1 --measures protest --test-weeks 3   # 1-minute smoke run
hdfs dfs -ls /gdelt/models                         # saved pipeline models
scripts/stack.sh hdfs-stop
```

Load a saved model in PySpark:

```python
from pyspark.ml import PipelineModel
m = PipelineModel.load("hdfs://localhost:9000/gdelt/models/m1_gbt_conflict")
panel = spark.read.parquet("hdfs://localhost:9000/gdelt/ml/panel")
m.transform(panel).select("country", "week", "prediction").show()
```

## Reading the result

A model counts only if it beats **all three** baselines (last week, 4-week mean, own median),
and the sign test p is below 0.05. Current verdict: M1 yes (LightGBM and MLlib for conflict and
cooperation); M2 no (the "already rising" rule is as good).
