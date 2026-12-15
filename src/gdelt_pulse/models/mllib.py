"""M1 and M2 trained with Spark MLlib, reading from and writing to HDFS.

The LightGBM versions (m1_gbm.py, m2_warning.py) train in one Python process. This module trains the
same two tasks with Spark's own learners, so the whole path runs on the Hadoop stack:

    HDFS /gdelt/gold/country_day  --Spark-->  weekly table  -->  feature panel  -->  HDFS /gdelt/ml/panel
    HDFS /gdelt/ml/panel  --MLlib Pipeline (StringIndexer, Imputer, VectorAssembler, GBT / linear)-->
    predictions  -->  HDFS /gdelt/ml/predictions/<task>     final models  -->  HDFS /gdelt/models/<name>

The features are built by the same tested code as the LightGBM models (m2_warning.panel, a superset of
M1's), so a difference in results comes from the learner, not from different inputs. Evaluation rules
are the same as well: rolling origin over the last test weeks, never a random split.

Spark's tree learners cannot take missing values, so the pipeline fills gaps with the training median
(Imputer). LightGBM handles gaps natively; that is one real difference between the two.
"""
from __future__ import annotations

import numpy as np
import pandas as pd

from ..analytics.pulse import MEASURES
from . import m1_gbm, m2_warning

PANEL = "/gdelt/ml/panel"
PRED = "/gdelt/ml/predictions"
MODELS = "/gdelt/models"


def weekly_from_hdfs(spark, uri: str) -> pd.DataFrame:
    """Country-week table computed by Spark from the gold country_day table on HDFS (weeks start Monday)."""
    from pyspark.sql import functions as F
    num = [*MEASURES, "other", "total_events", "sum_goldstein", "sum_tone", "sum_articles"]
    cd = spark.read.parquet(f"{uri}/gdelt/gold/country_day")
    w = (cd.withColumn("week", F.to_date(F.date_trunc("week", F.col("date"))))
           .groupBy("country", "week")
           .agg(*[F.sum(c).alias(c) for c in num], F.countDistinct("date").alias("days")))
    pdf = w.toPandas()
    pdf["week"] = pd.to_datetime(pdf["week"])
    for c in num:
        pdf[c] = pdf[c].astype("int64") if c in (*MEASURES, "other", "total_events") else pdf[c].astype(float)
    for m in MEASURES:
        pdf[f"{m}_share"] = pdf[m] / pdf["total_events"]
    return pdf.sort_values(["country", "week"]).reset_index(drop=True)


def panel_columns() -> list[str]:
    cols = {"country", "week", "region"}
    for m in MEASURES:
        cols |= set(m2_warning.features(m)) | {f"{m}_y", f"{m}_spike", f"{m}_zpast", f"{m}_zpast_lag1"}
    return sorted(cols)


def to_spark_panel(spark, p: pd.DataFrame):
    """Pandas panel -> Spark DataFrame with doubles everywhere (Imputer needs them) and region as text."""
    q = p[panel_columns()].copy()
    q["region"] = q["region"].astype(str).replace({"nan": None})
    q["week"] = q["week"].dt.date
    for c in q.columns:
        if c not in ("country", "week", "region"):
            q[c] = q[c].astype(float)
    num = [c for c in q.columns if c not in ("country", "week", "region")]
    return spark.createDataFrame(q).replace(float("nan"), None, subset=num)  # pandas NaN -> SQL NULL


def _pipeline(feats: list[str], label: str, learner: str, weight: str | None = None, seed: int = 0):
    from pyspark.ml import Pipeline
    from pyspark.ml.classification import GBTClassifier, LogisticRegression
    from pyspark.ml.feature import Imputer, OneHotEncoder, StandardScaler, StringIndexer, VectorAssembler
    from pyspark.ml.regression import GBTRegressor, LinearRegression

    num = [f for f in feats if f != "region"]
    filled = [f"{f}__f" for f in num]
    stages = [StringIndexer(inputCol="region", outputCol="region_idx", handleInvalid="keep"),
              Imputer(inputCols=num, outputCols=filled, strategy="median")]
    trees = dict(maxIter=100, maxDepth=4, stepSize=0.1, subsamplingRate=0.8,
                 featureSubsetStrategy="0.8", minInstancesPerNode=20, seed=seed)
    if learner in ("gbt_reg", "gbt_clf"):
        stages.append(VectorAssembler(inputCols=filled + ["region_idx"], outputCol="features"))
        if learner == "gbt_reg":
            stages.append(GBTRegressor(labelCol=label, **trees))
        else:
            stages.append(GBTClassifier(labelCol=label, weightCol=weight, **trees))
    else:  # linear models: one-hot region, standardised inputs
        stages += [OneHotEncoder(inputCols=["region_idx"], outputCols=["region_oh"], handleInvalid="keep"),
                   VectorAssembler(inputCols=filled + ["region_oh"], outputCol="raw"),
                   StandardScaler(inputCol="raw", outputCol="features", withMean=True)]
        if learner == "linear":
            stages.append(LinearRegression(labelCol=label, regParam=0.01, elasticNetParam=0.0))
        else:
            stages.append(LogisticRegression(labelCol=label, weightCol=weight, regParam=0.01, maxIter=200))
    return Pipeline(stages=stages)


def _importances(model, feats: list[str], top: int = 8) -> dict:
    """GBT feature importances mapped back to feature names (region is one column)."""
    names = [f for f in feats if f != "region"] + ["region"]
    imp = model.stages[-1].featureImportances.toArray()
    s = pd.Series(imp[:len(names)], index=names).sort_values(ascending=False)
    return {k: round(float(v), 3) for k, v in s.head(top).items()}


def _blocks(weeks: list, test_weeks: int, refit_every: int) -> list[list]:
    tw = weeks[-test_weeks:]
    return [tw[i:i + refit_every] for i in range(0, len(tw), refit_every)]


def evaluate_m1(panel, measure: str, test_weeks: int = 25, refit_every: int = 1,
                save_to: str | None = None) -> tuple[dict, pd.DataFrame]:
    from pyspark.sql import functions as F
    m = measure
    feats = m1_gbm.features(m)
    y = f"{m}_y"
    d = panel.where(F.col(y).isNotNull() & F.col(f"{m}_lag1").isNotNull()).cache()
    weeks = sorted(r[0] for r in d.select("week").distinct().collect())
    out = []
    for block in _blocks(weeks, test_weeks, refit_every):
        train = d.where(F.col("week") < block[0])
        test = d.where(F.col("week").isin(block))
        cols = ["country", "week", y, f"{m}_lag1", f"{m}_mean4", f"{m}_median_past"]
        g = _pipeline(feats, y, "gbt_reg").fit(train).transform(test).select(*cols, F.col("prediction").alias("gbt"))
        lin = (_pipeline(feats, y, "linear").fit(train).transform(test)
               .select("country", "week", F.col("prediction").alias("linear")))
        out.append(g.join(lin, ["country", "week"]).toPandas())
    r = pd.concat(out, ignore_index=True).rename(columns={y: "y", f"{m}_lag1": "persistence"})
    r["mean4"] = r[f"{m}_mean4"].fillna(r["persistence"])
    r["median_past"] = r[f"{m}_median_past"].fillna(r["persistence"])
    models = ["persistence", "mean4", "median_past", "linear", "gbt"]
    mae = {k: float(100 * np.mean(np.abs(r[k] - r["y"]))) for k in models}
    best = min(("persistence", "mean4", "median_past"), key=mae.get)
    eg, eb = np.abs(r["gbt"] - r["y"]), np.abs(r[best] - r["y"])
    w, lo = int((eg < eb).sum()), int((eg > eb).sum())
    final = _pipeline(feats, y, "gbt_reg").fit(d)
    if save_to:
        final.write().overwrite().save(save_to)
    d.unpersist()
    res = {"measure": m, "test_weeks": len(weeks[-test_weeks:]), "test_from": str(weeks[-test_weeks]),
           "refit_every": refit_every, "test_rows": len(r), "places": int(r["country"].nunique()),
           "mae_pp": mae, "best_baseline": best,
           "gbt_vs_best_baseline": {"closer": w, "further": lo, "sign_test_p": m1_gbm._sign_test_p(w, lo)},
           "beats_all_baselines": bool(mae["gbt"] < mae[best]),
           "top_features": _importances(final, feats), "model_path": save_to}
    r["measure"] = m
    return res, r[["measure", "country", "week", "y", *models]]


def evaluate_m2(panel, measure: str, test_weeks: int = 25, refit_every: int = 1,
                save_to: str | None = None) -> tuple[dict, pd.DataFrame]:
    from pyspark.ml.functions import vector_to_array
    from pyspark.sql import functions as F
    m = measure
    feats = m2_warning.features(m)
    lab = f"{m}_spike"
    d = panel.where(F.col(lab).isNotNull() & F.col(f"{m}_lag1").isNotNull()).cache()
    weeks = sorted(r[0] for r in d.select("week").distinct().collect())

    def weighted(df):  # positives up-weighted as in M2's weighted LightGBM setting (capped at 20)
        pos = df.agg(F.avg(lab)).first()[0]
        wpos = min(20.0, (1 - pos) / max(pos, 1e-3))
        return df.withColumn("w", F.when(F.col(lab) == 1, wpos).otherwise(1.0))

    out = []
    for block in _blocks(weeks, test_weeks, refit_every):
        train = weighted(d.where(F.col("week") < block[0]))
        if train.agg(F.sum(lab)).first()[0] < 5:
            continue
        test = d.where(F.col("week").isin(block))
        cols = ["country", "week", lab, f"{m}_zpast", f"{m}_zpast_lag1"]
        g = (_pipeline(feats, lab, "gbt_clf", weight="w").fit(train).transform(test)
             .select(*cols, vector_to_array("probability")[1].alias("gbt")))
        lr = (_pipeline(feats, lab, "logistic", weight="w").fit(train).transform(test)
              .select("country", "week", vector_to_array("probability")[1].alias("logistic")))
        out.append(g.join(lr, ["country", "week"]).toPandas())
    r = pd.concat(out, ignore_index=True).rename(columns={lab: "y", f"{m}_zpast": "z"})
    r["rising"] = r[f"{m}_zpast_lag1"].fillna(-99)
    yv = r["y"].to_numpy(int)
    models = ("rising", "logistic", "gbt")
    ap = {k: m2_warning._ap(yv, r[k].to_numpy()) for k in models}
    auc = {k: m2_warning._auc(yv, r[k].to_numpy()) for k in models}
    top = {k: float(r.sort_values(k, ascending=False).groupby("week").head(m2_warning.TOP_K)
                    .groupby("week")["y"].mean().mean()) for k in models}
    final = _pipeline(feats, lab, "gbt_clf", weight="w").fit(weighted(d))
    if save_to:
        final.write().overwrite().save(save_to)
    d.unpersist()
    res = {"measure": m, "test_weeks": int(r["week"].nunique()), "test_from": str(r["week"].min()),
           "refit_every": refit_every, "test_rows": len(r), "spikes": int(yv.sum()), "base_rate": float(yv.mean()),
           "average_precision": ap, "roc_auc": auc, "precision_top10": top,
           "beats_baselines": bool(ap["gbt"] > max(ap["rising"], ap["logistic"])),
           "top_features": _importances(final, feats), "model_path": save_to}
    r["measure"] = m
    return res, r[["measure", "country", "week", "y", "z", *models]]
