"""The cleaning rules of schema.py as Spark column expressions, written once.

The batch job, its quality funnel, the engine check and the streaming job all apply the same
rules: a usable event has a valid SQLDATE, a non-empty place code, and was added to the daily
files at most MAX_LAG_DAYS after it happened; its kind comes from the CAMEO root code. Each of
them used to spell these expressions out separately, so a change in one place could silently
make the engines disagree. They now all import them from here.

(The MapReduce mapper and the pandas oracle are plain Python and keep their own copies;
tests/test_schema.py checks that their constants match schema.py.)
"""
from __future__ import annotations

from pyspark.sql import Column, functions as F

from .schema import CONFLICT_ROOTS, COOPERATION_ROOTS, MAX_LAG_DAYS, PROTEST_ROOTS


def to_date(col: str) -> Column:
    """YYYYMMDD text -> date; malformed values become NULL instead of failing the job."""
    return F.expr(f"to_date(try_to_timestamp({col}, 'yyyyMMdd'))")


def has_place_and_date(date: Column, country: Column) -> Column:
    return date.isNotNull() & country.isNotNull() & (country != "")


def reported_in_time(date: Column, added: Column) -> Column:
    """Drop late-reported old events (decision of 2026-11-06 in docs/project/decision-log.md)."""
    return F.datediff(added, date) <= MAX_LAG_DAYS


def is_kept(date: Column, added: Column, country: Column) -> Column:
    return has_place_and_date(date, country) & reported_in_time(date, added)


def group_of(root: Column) -> Column:
    """CAMEO root code -> protest / conflict / cooperation / other."""
    return (F.when(root.isin(*PROTEST_ROOTS), "protest")
             .when(root.isin(*CONFLICT_ROOTS), "conflict")
             .when(root.isin(*COOPERATION_ROOTS), "cooperation")
             .otherwise("other"))


def count_group(name: str, group: str = "group") -> Column:
    """Number of rows of one kind, for use inside agg()."""
    return F.sum((F.col(group) == name).cast("long")).alias(name)
