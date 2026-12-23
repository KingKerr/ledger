import json
from pathlib import Path

import typer

from ledger.bronze import ingest_pending, land_batches
from ledger.generator import generate as _generate
from ledger.silver import build_silver, headcount_as_of, restatement
from ledger.spark import data_dir, get_spark
from ledger.gold import build_gold

app = typer.Typer(help="Ledger CLI", no_args_is_help=True)


def _root() -> Path:
    return Path(data_dir())


def _echo(obj) -> None:
    typer.echo(json.dumps(obj, indent=2, default=str))


@app.command()
def generate(seed: int = 42, employees: int = 3000, out: str = ""):
    """Generate synthetic feeds, ground truth, and the anomaly manifest."""
    _echo(_generate(out or data_dir(), seed=seed, n_initial=employees))


@app.command()
def land():
    """Split raw feeds into monthly landing batches."""
    _echo(land_batches(_root(), _root() / "landing"))


@app.command()
def ingest(source: str):
    """Ingest pending landing batches (hris, comp, or ats) into bronze."""
    res = ingest_pending(get_spark(), source, _root() / "landing", _root() / "lakehouse")
    _echo({"batches": len(res),
           "ingested": sum(r["status"] == "ingested" for r in res),
           "skipped": sum(r["status"] == "skipped" for r in res),
           "rejected": sum(r["status"] == "rejected" for r in res),
           "rows_valid": sum(r["rows_valid"] for r in res),
           "rows_quarantined": sum(r["rows_quarantined"] for r in res)})


@app.command()
def silver():
    """Build bitemporal silver history tables."""
    _echo(build_silver(get_spark(), _root() / "lakehouse"))


@app.command("as-of")
def as_of_cmd(valid: str = typer.Option(...), known: str = typer.Option(...),
              contractors: bool = False):
    """Headcount as true on VALID, as known on KNOWN."""
    n = headcount_as_of(get_spark(), _root() / "lakehouse", valid, known, contractors)
    _echo({"valid": valid, "known": known, "include_contractors": contractors, "headcount": n})


@app.command()
def restate(valid: str = typer.Option(...), known_a: str = typer.Option(...),
            known_b: str = typer.Option(...)):
    """Compare what we believed about VALID on two different knowledge dates."""
    _echo(restatement(get_spark(), _root() / "lakehouse", valid, known_a, known_b))

@app.command()
def gold():
    """Build gold metrics from silver and bronze."""
    _echo(build_gold(get_spark(), _root() / "lakehouse"))


@app.command()
def metric(name: str, basis: str = "latest", dept: str = "ALL", last: int = 6):
    """Show recent values of a metric, one column per definition version."""
    df = get_spark().read.format("delta").load(str(_root() / "lakehouse/gold/metrics_monthly"))
    pdf = (df.where(f"metric = '{name}' AND basis = '{basis}' AND dept = '{dept}'")
             .select("month_end", "metric_version", "value").toPandas())
    wide = pdf.pivot(index="month_end", columns="metric_version", values="value").sort_index()
    typer.echo(wide.tail(last).round(4).to_string())


@app.command()
def version():
    typer.echo("ledger 0.1.0")