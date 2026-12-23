import json
from pathlib import Path
from typing import Optional 
import typer
from delta import DeltaTable
from pyspark.sql import functions as F
from ledger.bronze import ingest_pending, land_batches
from ledger.generator import generate as _generate
from ledger.silver import build_silver, headcount_as_of, restatement
from ledger.spark import data_dir, get_spark
from ledger.gold import build_gold
from ledger.bronze import purge_batch
from ledger.quality import run_all, save_outcomes
from ledger.chaos import SCENARIOS, build_baseline, run_scenario, write_report
from ledger.secure import AccessDenied, Principal, SecureAccess
from ledger.redteam import run_redteam, write_report as write_redteam_report
from ledger.lineage import Lineage
from ledger.qa import Answerer, build_index
from ledger.quality import save_outcomes
from ledger.tracer import Claim, Tracer, evaluate, make_cases

REPO = Path(__file__).resolve().parents[2]

app = typer.Typer(help="Ledger CLI", no_args_is_help=True)
chaos_app = typer.Typer(help="Failure-injection harness", no_args_is_help=True)
app.add_typer(chaos_app, name="chaos")

secure_app = typer.Typer(help="Governed data access", no_args_is_help=True)
app.add_typer(secure_app, name="secure")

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
def ingest(source: str, month: Optional[list[str]] = typer.Option(None, "--month"),
           force: bool = False):
    """Ingest pending landing batches. Use --month YYYY-MM (repeatable) and --force to reprocess."""
    res = ingest_pending(get_spark(), source, _root() / "landing", _root() / "lakehouse",
                         months=month or None, force=force)
    _echo({"batches": len(res),
           "ingested": sum(r["status"] == "ingested" for r in res),
           "skipped": sum(r["status"] == "skipped" for r in res),
           "rejected": sum(r["status"] == "rejected" for r in res),
           "rows_valid": sum(r["rows_valid"] for r in res),
           "rows_quarantined": sum(r["rows_quarantined"] for r in res)})
    if any(r["status"] == "rejected" for r in res):
        raise typer.Exit(1)


@app.command()
def check():
    """Run every data-quality check. Exit code 1 if any ERROR-level check fails."""
    spark, lake = get_spark(), _root() / "lakehouse"
    outcomes = run_all(spark, lake)
    save_outcomes(spark, lake, outcomes)
    for o in outcomes:
        status = "PASS" if o.passed else o.severity
        typer.echo(f"{status:5} {o.name:40} {o.metadata}")
    if any(not o.passed and o.severity == "ERROR" for o in outcomes):
        raise typer.Exit(1)


@app.command()
def batches(source: str, last: int = 10):
    """Show recent ingest-log entries for a source."""
    df = get_spark().read.format("delta").load(str(_root() / "lakehouse/ops/ingest_log"))
    (df.where(f"source = '{source}'").orderBy(F.col("ingested_at").desc())
       .select("batch_id", "file", "status", "rows_in", "rows_quarantined", "warnings")
       .show(last, truncate=False))


@app.command()
def purge(source: str, batch_id: str):
    """Remove one batch's rows from bronze and quarantine, and log it as purged."""
    _echo(purge_batch(get_spark(), _root() / "lakehouse", source, batch_id))


@app.command("table-history")
def table_history(layer: str, name: str, limit: int = 10):
    """Show Delta versions for a table, for example: table-history gold metrics_monthly."""
    dt = DeltaTable.forPath(get_spark(), str(_root() / "lakehouse" / layer / name))
    dt.history(limit).select("version", "timestamp", "operation").show(truncate=False)


@app.command()
def restore(layer: str, name: str, version: int = typer.Option(...)):
    """Roll a table back to an earlier Delta version."""
    DeltaTable.forPath(get_spark(), str(_root() / "lakehouse" / layer / name)).restoreToVersion(version)
    typer.echo(f"restored {layer}/{name} to version {version}")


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

def _croot() -> Path:
    return _root() / "chaos"


@chaos_app.command("baseline")
def chaos_baseline(seed: int = 11):
    """Build the chaos world: pre-delivery lake, clean delivery files, and reference lake."""
    _echo(build_baseline(_croot(), seed=seed))


@chaos_app.command("list")
def chaos_list():
    for s in SCENARIOS.values():
        typer.echo(f"{s.name:24} {s.kind:12} expected={s.expected:16} {s.description}")


@chaos_app.command("run")
def chaos_run(scenario: str = "all",
              volume: bool = typer.Option(True, "--volume/--no-volume")):
    """Run scenarios and write the scorecard under docs/."""
    spark = get_spark()
    chosen = list(SCENARIOS.values()) if scenario == "all" else [SCENARIOS[scenario]]
    store = _croot() / f"results_{'volume' if volume else 'no_volume'}.json"
    results = json.loads(store.read_text()) if store.exists() else {}
    for sc in chosen:
        r = run_scenario(spark, _croot(), sc, volume=volume)
        results[sc.name] = r
        store.write_text(json.dumps(results, indent=2, default=str))
        typer.echo(f"{sc.name:24} expected={r['expected']:15} actual={r['actual']:15} "
                   f"match={r['matches']} recovery_s={r['recovery_seconds']} "
                   f"detected_by={r['detected_by']}")
    docs = Path(__file__).resolve().parents[2] / "docs"
    name = "chaos_scorecard.md" if volume else "chaos_scorecard_no_volume.md"
    write_report(results, docs / name, volume)

@secure_app.command("query")
def secure_query(user: str, dataset: str,
                 where: Optional[list[str]] = typer.Option(None, "--where"),
                 limit: int = 10, valid: str = "2026-11-30", known: str = "9999-12-30"):
    """Read a dataset as a registered USER. Example: ledger secure query ana employees"""
    sa = SecureAccess(get_spark(), _root() / "lakehouse")
    filters = dict(w.split("=", 1) for w in (where or []))
    try:
        df = sa.read(user, dataset, valid, known, filters, limit, purpose="cli")
    except AccessDenied as e:
        typer.echo(f"DENIED: {e}")
        raise typer.Exit(2)
    typer.echo(df.to_string(index=False))


@secure_app.command("audit")
def secure_audit(last: int = 15):
    """Show the most recent audit entries."""
    df = get_spark().read.format("delta").load(str(_root() / "lakehouse/ops/audit_log"))
    (df.orderBy(F.col("seq").desc())
       .select("seq", "ts", "user", "role", "dataset", "outcome", "rows_returned")
       .show(last, truncate=False))


@secure_app.command("verify-audit")
def secure_verify_audit():
    res = SecureAccess(get_spark(), _root() / "lakehouse").verify_audit()
    _echo(res)
    if not res["ok"]:
        raise typer.Exit(1)

@app.command()
def redteam(mode: str = "both"):
    """Attack the governed access layer: mode is vulnerable, hardened, or both."""
    modes = ("vulnerable", "hardened") if mode == "both" else (mode,)
    results = run_redteam(get_spark(), _root() / "lakehouse", modes)
    write_redteam_report(results, Path(__file__).resolve().parents[2] / "docs/redteam_report.md")
    for m, r in results.items():
        leaked = [n for n, x in r.items() if x.leaked]
        errors = [n for n, x in r.items() if x.error]
        typer.echo(f"{m:11} leaked={leaked} errors={errors}")

@app.command()
def trace(metric: str, month: str, a: float, b: float, dept: str = "ALL",
          dept_b: Optional[str] = None, label_a: str = "Report A", label_b: str = "Report B"):
    """Explain why two reported numbers disagree. Example: ledger trace headcount 2025-06-30 520 478"""
    sa = SecureAccess(get_spark(), _root() / "lakehouse")
    finding = Tracer(sa).investigate(Claim(metric, month, a, b, dept, dept_b, label_a, label_b))
    typer.echo(finding.to_markdown())


@app.command("trace-eval")
def trace_eval():
    """Score the tracer on seeded discrepancy cases built from the published metrics."""
    sa = SecureAccess(get_spark(), _root() / "lakehouse")
    res = evaluate(Tracer(sa), make_cases(sa))
    typer.echo(res.to_string(index=False))
    acc = res["correct"].mean()
    typer.echo(f"\naccuracy: {acc:.0%} ({int(res['correct'].sum())}/{len(res)})")
    lines = ["# Tracer evaluation", "", f"Accuracy: {acc:.0%} on {len(res)} seeded cases.", "",
             "| Case | Expected | Actual | Correct | Confidence |", "|---|---|---|---|---|"]
    lines += [f"| {r.case} | {r.expected} | {r.actual} | {r.correct} | {r.confidence:.0%} |"
              for r in res.itertuples()]
    (REPO / "docs" / "tracer_eval.md").write_text("\n".join(lines) + "\n")


@app.command()
def ask(user: str, question: str):
    """Ask a grounded question as USER. Example: ledger ask ana "What feeds gold.metrics_monthly?" """
    sa = SecureAccess(get_spark(), _root() / "lakehouse")
    qa = Answerer(sa, build_index(REPO), Lineage.load(REPO / "docs_ai" / "lineage.yaml"))
    ans = qa.ask(user, question)
    typer.echo(ans.text)
    typer.echo(f"\nsources: {', '.join(ans.citations) or 'none'}"
               + (f"  [refused: {ans.reason}]" if ans.refused else ""))


@app.command()
def lineage(node: str, down: bool = False):
    """Show upstream (default) or downstream lineage for a node, such as bronze.hris."""
    lin = Lineage.load(REPO / "docs_ai" / "lineage.yaml")
    if node not in lin.nodes:
        typer.echo(f"Unknown node. Known: {', '.join(sorted(lin.nodes))}")
        raise typer.Exit(2)
    for e in (lin.edges_down(node) if down else lin.edges_up(node)):
        typer.echo(f"{e['from']} -> {e['to']}: {e['how']}")

@app.command()
def version():
    typer.echo("ledger 0.1.0")