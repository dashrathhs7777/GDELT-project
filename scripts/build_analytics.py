"""Gold country_day -> weekly pulse table, forecasting check and attention atlas (pandas; inputs are small)."""
import json
import sys
from pathlib import Path

import pandas as pd

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))
from gdelt_pulse.analytics.pulse import MEASURES, build  # noqa: E402
from gdelt_pulse.models.baseline import evaluate  # noqa: E402
from gdelt_pulse.analytics import attention  # noqa: E402

if __name__ == "__main__":
    out = Path(__file__).resolve().parents[1] / "data" / "processed"
    w = build(pd.read_parquet(out / "country_day.parquet"))
    w.to_parquet(out / "country_week.parquet", index=False)
    res = [evaluate(w, m) for m in MEASURES]
    (out / "forecast_eval.json").write_text(json.dumps(res, indent=2))
    print(f"country_week: {len(w)} rows, {int(w['scored'].sum())} scored, "
          f"{w.loc[w['scored'], 'country'].nunique()} countries")
    print(json.dumps(res, indent=2))
    try:  # needs the context datasets (python scripts/fetch_context.py)
        at = attention.build(w)
    except FileNotFoundError as e:
        print(f"attention atlas skipped: {e}")
    else:
        at.to_parquet(out / "country_context.parquet", index=False)
        first, last = str(w["week"].min().date()), str(w["week"].max().date())
        (out.parents[1] / "docs" / "results" / "attention.md").write_text(
            attention.report(at, w["week"].nunique(), first, last))
        print(f"attention atlas: {len(at)} places -> docs/results/attention.md")
