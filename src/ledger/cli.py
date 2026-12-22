import json

import typer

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