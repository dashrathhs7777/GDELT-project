"""Country context from outside GDELT: ISO codes, population, GDP per capita, land borders.

Sources (fetched by scripts/fetch_context.py into data/external/, provenance in manifest.csv):
  country-codes.csv   github.com/datasets/country-codes   FIPS 10-4 <-> ISO 3166 crosswalk, UN regions
  population.csv      github.com/datasets/population      World Bank SP.POP.TOTL, 1960-2025
  gdp.csv             github.com/datasets/gdp             World Bank NY.GDP.MKTP.CD (current US$), to 2023
  country-borders.csv github.com/geodatasource/country-borders   land borders, ISO alpha-2 pairs

GDELT places use FIPS 10-4 codes; the World Bank uses ISO alpha-3. The crosswalk is by code,
not by name. Indicators follow the "look backwards only" rule in docs/explanation/proposal.md: a week in
year Y gets the latest value from year Y-1 or earlier.
"""
from __future__ import annotations

from functools import lru_cache
from pathlib import Path

import pandas as pd

EXT = Path(__file__).resolve().parents[3] / "data" / "external"
# The crosswalk joins some FIPS codes into one cell ("GZWE" = Gaza + West Bank, "RIKV" = Serbia
# + Kosovo); these are split here. Kosovo is XKX in World Bank files. NL is listed for both the
# Netherlands and the Caribbean Netherlands; GDELT's NL is the Netherlands.
SPLIT = {"GZWE": {"GZ": "PSE", "WE": "PSE"}, "RIKV": {"RI": "SRB", "KV": "XKX"},
         "SVJN": {"SV": "SJM", "JN": "SJM"}}
PREFER = {"NL": "NLD"}


def _need(name: str) -> Path:
    p = EXT / name
    if not p.exists():
        raise FileNotFoundError(f"{p} missing; run python scripts/fetch_context.py")
    return p


@lru_cache
def codes() -> pd.DataFrame:
    """One row per FIPS code: fips, iso2, iso3, name, region, subregion."""
    cc = pd.read_csv(_need("country-codes.csv"), keep_default_na=False, dtype=str)
    cc = cc.rename(columns={"FIPS": "fips", "ISO3166-1-Alpha-2": "iso2", "ISO3166-1-Alpha-3": "iso3",
                            "CLDR display name": "name", "Region Name": "region",
                            "Sub-region Name": "subregion"})
    cc = cc[cc["fips"].str.fullmatch(r"[A-Z]{2}(?:[A-Z]{2})*")][["fips", "iso2", "iso3", "name", "region", "subregion"]]
    rows = []
    for _, r in cc.iterrows():
        for f, iso3 in SPLIT.get(r["fips"], {r["fips"]: r["iso3"]}).items():
            rows.append({**r.to_dict(), "fips": f, "iso3": iso3,
                         "iso2": r["iso2"] if iso3 == r["iso3"] else ""})
    out = pd.DataFrame(rows)
    out.loc[out["fips"] == "KV", ["iso2", "name"]] = ["XK", "Kosovo"]
    out["_pref"] = [PREFER.get(f) == i for f, i in zip(out["fips"], out["iso3"], strict=True)]
    return (out.sort_values("_pref", ascending=False).drop_duplicates("fips")
               .drop(columns="_pref").sort_values("fips").reset_index(drop=True))


def _indicator(file: str, name: str) -> pd.DataFrame:
    d = pd.read_csv(_need(file))
    return d.rename(columns={"Country Code": "iso3", "Year": "year", "Value": name})[["iso3", "year", name]]


@lru_cache
def indicators() -> pd.DataFrame:
    """iso3, year, population, gdp_usd, gdp_per_capita (World Bank, annual)."""
    d = _indicator("population.csv", "population").merge(_indicator("gdp.csv", "gdp_usd"),
                                                           on=["iso3", "year"], how="left")
    d["gdp_per_capita"] = d["gdp_usd"] / d["population"]
    return d


def as_of(year: int, lag: int = 1) -> pd.DataFrame:
    """Latest known value of each indicator at the start of `year` (value from year-lag or earlier)."""
    d = indicators()
    d = d[d["year"] <= year - lag].sort_values("year")
    out = d.groupby("iso3").last()  # last non-null per column
    return out.drop(columns="year").reset_index()


def attach(df: pd.DataFrame, time_col: str = "week") -> pd.DataFrame:
    """Add iso3, region, population and gdp_per_capita to a table keyed by FIPS `country`."""
    c = codes()[["fips", "iso3", "region", "subregion"]].rename(columns={"fips": "country"})
    out = df.merge(c, on="country", how="left")
    years = pd.to_datetime(out[time_col]).dt.year
    parts = []
    for y in sorted(years.unique()):
        parts.append(as_of(int(y)).assign(_year=y))
    ind = pd.concat(parts, ignore_index=True)
    out["_year"] = years
    out = out.merge(ind, on=["iso3", "_year"], how="left").drop(columns="_year")
    return out


@lru_cache
def neighbours() -> dict[str, list[str]]:
    """FIPS code -> FIPS codes of countries sharing a land border."""
    b = pd.read_csv(_need("country-borders.csv"), keep_default_na=False, dtype=str)
    iso2_to_fips = {}
    for _, r in codes().iterrows():
        iso2_to_fips.setdefault(r["iso2"], r["fips"])
    out: dict[str, list[str]] = {}
    for _, r in b.iterrows():
        a, n = iso2_to_fips.get(r["country_code"]), iso2_to_fips.get(r["country_border_code"])
        if a and n and a != n:
            out.setdefault(a, []).append(n)
    if "IS" in out:  # Israel borders Gaza and the West Bank, which GDELT codes separately
        out["IS"] += ["GZ", "WE"]
        out.setdefault("GZ", []).extend(["IS", "EG"])
        out.setdefault("WE", []).extend(["IS", "JO"])
    return {k: sorted(set(v)) for k, v in out.items()}
