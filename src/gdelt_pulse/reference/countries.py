"""Country code lookups.

GDELT uses two code systems in one record: the place an event happened (ActionGeo) is a
2-letter FIPS 10-4 code, while actor countries are 3-letter CAMEO codes. Both lookups are
GDELT's own files; the crosswalk between them is by matching names, which covers 215 codes.
"""
from __future__ import annotations

import csv
from functools import lru_cache
from pathlib import Path

HERE = Path(__file__).parent
# GDELT's FIPS lookup file carries some outdated or unwieldy names.
RENAME = {"LO": "Slovakia", "VM": "Vietnam", "CF": "Congo (Brazzaville)", "CG": "DR Congo",
          "IV": "Côte d'Ivoire", "TT": "Timor-Leste", "BM": "Myanmar"}
NOT_PLACES = {"OS"}  # "Oceans"


def _read(name: str) -> dict[str, str]:
    with open(HERE / name, encoding="utf-8", errors="replace") as f:
        return {r[0].strip(): r[1].strip() for r in csv.reader(f, delimiter="\t")
                if len(r) > 1 and r[0] != "CODE"}


@lru_cache
def fips() -> dict[str, str]:
    return {**_read("fips_countries.tsv"), **RENAME}


@lru_cache
def cameo() -> dict[str, str]:
    return _read("cameo_countries.tsv")


@lru_cache
def fips_to_cameo() -> dict[str, str]:
    by_name = {v.lower(): k for k, v in cameo().items()}
    raw = _read("fips_countries.tsv")
    return {k: by_name[v.lower()] for k, v in raw.items() if v.lower() in by_name}


def name(code: str) -> str:
    """Place name for a FIPS code; the code itself if unknown."""
    return fips().get(code, code)
