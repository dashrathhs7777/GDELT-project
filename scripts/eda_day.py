"""Exploratory look at one raw GDELT 1.0 daily file: all 58 columns, value mixes, quality issues.

Usage (from anywhere):  python scripts/eda_day.py 20240625 [--sample 1000]
Reads data/staged/<day>.export.CSV.gz and writes a sample with column headers to
data/interim/gdelt_<day>_sample_<n>.csv (raw files have no header row).
"""
import argparse
import sys
from pathlib import Path

import pandas as pd

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))
from gdelt_pulse.pipeline.schema import ROOT_NAMES
COLS = """GLOBALEVENTID SQLDATE MonthYear Year FractionDate Actor1Code Actor1Name Actor1CountryCode
Actor1KnownGroupCode Actor1EthnicCode Actor1Religion1Code Actor1Religion2Code Actor1Type1Code Actor1Type2Code
Actor1Type3Code Actor2Code Actor2Name Actor2CountryCode Actor2KnownGroupCode Actor2EthnicCode Actor2Religion1Code
Actor2Religion2Code Actor2Type1Code Actor2Type2Code Actor2Type3Code IsRootEvent EventCode EventBaseCode EventRootCode
QuadClass GoldsteinScale NumMentions NumSources NumArticles AvgTone Actor1Geo_Type Actor1Geo_FullName
Actor1Geo_CountryCode Actor1Geo_ADM1Code Actor1Geo_Lat Actor1Geo_Long Actor1Geo_FeatureID Actor2Geo_Type
Actor2Geo_FullName Actor2Geo_CountryCode Actor2Geo_ADM1Code Actor2Geo_Lat Actor2Geo_Long Actor2Geo_FeatureID
ActionGeo_Type ActionGeo_FullName ActionGeo_CountryCode ActionGeo_ADM1Code ActionGeo_Lat ActionGeo_Long
ActionGeo_FeatureID DATEADDED SOURCEURL""".split()
ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
ap.add_argument("day", help="YYYYMMDD, a file in data/staged/")
ap.add_argument("--sample", type=int, default=1000, help="rows to save with headers (0 = none)")
a = ap.parse_args()
day = a.day
df = pd.read_csv(ROOT / f"data/staged/{day}.export.CSV.gz", sep="\t", header=None, names=COLS,
                 dtype={c: str for c in ["EventCode","EventBaseCode","EventRootCode","SQLDATE","DATEADDED"]}, low_memory=False)
pd.set_option("display.width", 200, "display.max_columns", 20, "display.max_colwidth", 60)
print(f"FILE {day}.export.CSV  rows={len(df):,}  columns={df.shape[1]}  memory={df.memory_usage(deep=True).sum()/1e6:.0f} MB\n")
print("== COLUMNS")
t = pd.DataFrame({"#": range(58), "column": COLS, "type": [str(df[c].dtype) for c in COLS],
                  "missing%": (df.isna().mean()*100).round(1).values, "unique": df.nunique().values,
                  "example": [str(df[c].dropna().iloc[0])[:45] if df[c].notna().any() else "" for c in COLS]})
print(t.to_string(index=False))
print("\n== ONE ROW, ALL COLUMNS (a protest event)")
r = df[df.EventRootCode == "14"].sort_values("NumMentions", ascending=False).iloc[0]
print(r.to_string())
df["kind"] = df.EventRootCode.map(lambda c: "protest" if c=="14" else "conflict" if c in {"15","16","17","18","19","20"} else "cooperation" if c in {"03","04","05","06","07","08"} else "other")
print("\n== KIND OF EVENT"); print((df.kind.value_counts(normalize=True)*100).round(1).to_string())
print("\n== QUADCLASS (1 verbal coop, 2 material coop, 3 verbal conflict, 4 material conflict)"); print((df.QuadClass.value_counts(normalize=True).sort_index()*100).round(1).to_string())
print("\n== TOP 10 EVENT TYPES (CAMEO root)")
v = df.EventRootCode.value_counts().head(10); print(pd.DataFrame({"name":[ROOT_NAMES.get(k,"") for k in v.index],"rows":v.values,"%":(v.values/len(df)*100).round(1)},index=v.index).to_string())
print("\n== TOP 10 PLACES (ActionGeo_CountryCode, FIPS codes)"); print(df.ActionGeo_CountryCode.value_counts().head(10).to_string())
print("\n== NUMERIC COLUMNS"); print(df[["GoldsteinScale","AvgTone","NumMentions","NumSources","NumArticles"]].describe(percentiles=[.5,.9,.99]).round(2).to_string())
lag = (pd.to_datetime(df.DATEADDED.str[:8], format="%Y%m%d") - pd.to_datetime(df.SQLDATE, format="%Y%m%d", errors="coerce")).dt.days
print("\n== REPORTING LAG (DATEADDED - SQLDATE, days)"); print(lag.describe(percentiles=[.5,.9,.99]).round(1).to_string()); print(f"rows more than 7 days late: {(lag>7).mean()*100:.1f}%  (dropped by the pipeline)")
print(f"\n== DATA QUALITY\nno place: {df.ActionGeo_CountryCode.isna().mean()*100:.1f}%   no Actor1: {df.Actor1Code.isna().mean()*100:.1f}%   no Actor2: {df.Actor2Code.isna().mean()*100:.1f}%   duplicate event IDs: {df.GLOBALEVENTID.duplicated().sum()}")
nd = df.duplicated(["SQLDATE","Actor1Code","Actor2Code","EventCode","ActionGeo_FullName"]).mean()*100
print(f"near-duplicates (same day, actors, event code, place): {nd:.1f}%")
dom = df.SOURCEURL.str.extract(r"https?://(?:www\.)?([^/]+)")[0]
print(f"distinct news sites: {dom.nunique():,}; top 5:"); print(dom.value_counts().head(5).to_string())
if a.sample:
    out = ROOT / f"data/interim/gdelt_{day}_sample_{a.sample}.csv"
    df.drop(columns="kind").sample(min(a.sample, len(df)), random_state=1).to_csv(out, index=False)
    print(f"\nsaved {a.sample:,}-row sample with headers -> {out.relative_to(ROOT)}")
