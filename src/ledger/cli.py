import json
import typer
from pathlib import Path 
from ledger.bronze import ingest_pending, land_batches
from ledger.spark import get_spark
from ledger.generator import generate as _generate
from ledger.spark import data_dir

app = typer.Typer(help="Ledger CLI", no_args_is_help=True)


@app.command()
def generate(seed: int = 42, employees: int = 3000, out: str = ""):
    """Generate synthetic source feeds, ground truth, and the anomaly manifest."""
    summary = _generate(out or data_dir(), seed=seed, n_initial=employees)
    typer.echo(json.dumps(summary, indent=2))


@app.command()
def version():
    typer.echo("ledger 0.1.0")

@app.command()
def land():
    """Split raw feeds into monthly landing batches."""
    typer.echo(json.dumps(land_batches(Path(data_dir()), Path(data_dir()) / "landing")))


@app.command()
def ingest(source: str):
    """Ingest pending landing batches for hris, comp, or ats into bronze."""
    root = Path(data_dir())
    res = ingest_pending(get_spark(), source, root / "landing", root / "lakehouse")
    typer.echo(json.dumps({
        "batches": len(res),
        "ingested": sum(r["status"] == "ingested" for r in res),
        "skipped": sum(r["status"] == "skipped" for r in res),
        "rejected": sum(r["status"] == "rejected" for r in res),
        "rows_valid": sum(r["rows_valid"] for r in res),
        "rows_quarantined": sum(r["rows_quarantined"] for r in res)}, indent=2))