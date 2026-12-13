"""Command line interface."""

from __future__ import annotations

import time
from datetime import timedelta
from decimal import Decimal
from pathlib import Path
from typing import Annotated

import typer
from rich.console import Console
from rich.table import Table

from shopelt import __version__
from shopelt.client import SourceClient
from shopelt.ingest import DEFAULT_LOOKBACK
from shopelt.pipeline import PipelineReport, run_pipeline
from shopelt.sim.server import SimServer
from shopelt.sim.world import World, parse_iso
from shopelt.warehouse import DEFAULT_PATH, connect

app = typer.Typer(help="An incremental ELT pipeline: API -> DuckDB -> dbt.", no_args_is_help=True)
console = Console()

DbOpt = Annotated[Path, typer.Option("--db", envvar="SHOPELT_DB", help="DuckDB file.")]
UrlOpt = Annotated[str, typer.Option("--api-url", envvar="SHOP_API_URL", help="Shop API base URL.")]
TokenOpt = Annotated[str | None, typer.Option("--token", envvar="SHOP_API_TOKEN")]


@app.callback(invoke_without_command=True)
def main(version: Annotated[bool, typer.Option("--version", is_eager=True)] = False) -> None:
    if version:
        console.print(f"shopelt {__version__}")
        raise typer.Exit()


def _print_report(report: PipelineReport) -> None:
    table = Table(header_style="bold", title="ingest")
    for col in ("entity", "status", "new", "dupes", "quarantined", "pages", "retries"):
        table.add_column(col, justify="left" if col in ("entity", "status") else "right")
    for r in report.ingest:
        status = "[green]ok[/]" if r.status == "ok" else "[red]failed[/]"
        table.add_row(
            r.entity,
            status,
            str(r.inserted),
            str(r.duplicates),
            str(r.quarantined),
            str(r.pages),
            str(r.retries),
        )
    console.print(table)
    for r in report.ingest:
        if r.error:
            console.print(f"[red]{r.entity}:[/] {r.error}")
    if report.dbt is None:
        console.print("[yellow]dbt skipped[/]")
    else:
        colour = "green" if report.dbt.success else "red"
        console.print(f"[{colour}]{report.dbt.summary()}[/]")
        for node in report.dbt.failed:
            console.print(f"  [red]{node.name}[/]: {node.message}")


@app.command()
def run(
    db: DbOpt = DEFAULT_PATH,
    api_url: UrlOpt = "http://127.0.0.1:8750",
    token: TokenOpt = None,
    lookback_hours: Annotated[float, typer.Option(help="Re-read this much recent history.")] = (
        DEFAULT_LOOKBACK.total_seconds() / 3600
    ),
    full_refresh: Annotated[
        bool, typer.Option(help="Ignore watermarks; rebuild all models.")
    ] = False,
    skip_dbt: Annotated[bool, typer.Option(help="Only ingest.")] = False,
) -> None:
    """Ingest from the API, then build and test the dbt models."""
    client = SourceClient(api_url, token)
    try:
        report = run_pipeline(
            client,
            db,
            lookback=timedelta(hours=lookback_hours),
            full_refresh=full_refresh,
            transform=not skip_dbt,
        )
    finally:
        client.close()
    _print_report(report)
    if not report.success:
        raise typer.Exit(1)


@app.command()
def status(db: DbOpt = DEFAULT_PATH) -> None:
    """Watermarks, recent batches and row counts."""
    if not Path(db).exists():
        console.print(f"[yellow]No warehouse at {db}. Run `shopelt run` first.[/]")
        raise typer.Exit(1)
    with connect(db, read_only=True) as con:
        marks = con.execute(
            "SELECT entity, watermark FROM raw._watermarks ORDER BY entity"
        ).fetchall()
        batches = con.execute(
            "SELECT entity, status, inserted, duplicates, quarantined, finished_at, error "
            "FROM raw._batches ORDER BY finished_at DESC LIMIT 8"
        ).fetchall()
        counts = {
            t: con.execute(f"SELECT count(*) FROM raw.{t}").fetchone()[0]
            for t in ("customers", "products", "orders", "quarantine")
        }
    console.print("[bold]Watermarks[/]")
    for entity, mark in marks:
        console.print(f"  {entity:<10} {mark:%Y-%m-%d %H:%M:%S}")
    console.print("[bold]Raw rows[/]  " + "  ".join(f"{k}={v}" for k, v in counts.items()))
    table = Table(title="last batches", header_style="bold")
    for col in ("entity", "status", "new", "dupes", "quarantined", "finished", "error"):
        table.add_column(col)
    for e, st, ins, dup, quar, fin, err in batches:
        table.add_row(
            e, st, str(ins), str(dup), str(quar), f"{fin:%m-%d %H:%M:%S}", (err or "")[:40]
        )
    console.print(table)


@app.command()
def serve(
    port: Annotated[int, typer.Option()] = 8750,
    host: Annotated[str, typer.Option()] = "127.0.0.1",
    seed: Annotated[int, typer.Option()] = 11,
    days: Annotated[int, typer.Option(help="Length of the simulated history.")] = 45,
    start_day: Annotated[int, typer.Option(help="Where the API's clock starts.")] = 10,
    token: TokenOpt = None,
) -> None:
    """Run the simulated shop API. Advance its clock with POST /_sim/advance?hours=24."""
    world = World(seed=seed, days=days)
    clock = world.start_dt + timedelta(days=start_day)
    with SimServer(world, now=clock, token=token, host=host, port=port) as server:
        console.print(
            f"Simulated shop API on [bold]{server.url}[/] (clock {clock:%Y-%m-%d}). Ctrl-C to stop."
        )
        try:
            while True:
                time.sleep(3600)
        except KeyboardInterrupt:
            console.print("Stopped.")


@app.command()
def reconcile(
    db: DbOpt = DEFAULT_PATH,
    seed: Annotated[int, typer.Option()] = 11,
    days: Annotated[int, typer.Option()] = 45,
    now: Annotated[str | None, typer.Option(help="The API clock to compare at (ISO).")] = None,
) -> None:
    """Compare the daily revenue mart with the simulator's ground truth."""
    world = World(seed=seed, days=days)
    at = parse_iso(now) if now else world.end_dt + timedelta(days=2)
    bad = _reconcile(db, world, at)
    if bad:
        raise typer.Exit(1)


def _reconcile(db: Path, world: World, at) -> int:
    truth = world.truth_daily_revenue_usd(at)
    with connect(db, read_only=True) as con:
        mart = dict(
            con.execute("SELECT placed_date, revenue_usd FROM marts.mart_daily_revenue").fetchall()
        )
    wrong = {
        d: (mart.get(d, Decimal(0)), truth.get(d, Decimal(0)))
        for d in sorted(set(mart) | set(truth))
        if mart.get(d, Decimal(0)) != truth.get(d, Decimal(0))
    }
    total_mart, total_truth = sum(mart.values()), sum(truth.values())
    if wrong:
        console.print(f"[red]{len(wrong)} of {len(truth)} days differ from the source.[/]")
        for day, (got, want) in list(wrong.items())[:10]:
            console.print(f"  {day}: warehouse {got}  source {want}  (off by {got - want})")
    else:
        console.print(
            f"[green]All {len(truth)} days match the source to the cent[/] "
            f"(total ${total_truth:,.2f})."
        )
    if total_mart != total_truth:
        console.print(f"  totals: warehouse ${total_mart:,.2f} vs source ${total_truth:,.2f}")
    return len(wrong)


@app.command()
def demo(
    days: Annotated[int, typer.Option(help="Simulated days of history.")] = 14,
    workdir: Annotated[Path, typer.Option(help="Where the demo warehouse is written.")] = Path(
        "data/demo"
    ),
    seed: Annotated[int, typer.Option()] = 11,
) -> None:
    """Run the whole pipeline offline, one simulated day at a time, then reconcile."""
    workdir.mkdir(parents=True, exist_ok=True)
    db = workdir / "warehouse.duckdb"
    for leftover in (db, Path(f"{db}.wal")):
        leftover.unlink(missing_ok=True)
    world = World(seed=seed, days=days, drift_day=days // 2)
    table = Table(title="one run per simulated day", header_style="bold")
    for col in ("api clock", "new order versions", "re-read (lookback)", "quarantined", "dbt"):
        table.add_column(col, justify="right")
    with SimServer(world, now=world.start_dt + timedelta(days=1)) as server:
        client = SourceClient(server.url, page_size=200)
        while server.now <= world.end_dt + timedelta(days=2):
            report = run_pipeline(client, db, now=server.now)
            orders = next(r for r in report.ingest if r.entity == "orders")
            table.add_row(
                f"{server.now:%Y-%m-%d}",
                str(orders.inserted),
                str(orders.duplicates),
                str(sum(r.quarantined for r in report.ingest)),
                "[green]pass[/]" if report.success else "[red]FAIL[/]",
            )
            if not report.success:
                console.print(table)
                _print_report(report)
                raise typer.Exit(1)
            server.now += timedelta(days=1)
        end = server.now - timedelta(days=1)
    console.print(table)
    console.print("\n[bold]Reconciling the revenue mart against the source's ground truth[/]")
    if _reconcile(db, world, end):
        raise typer.Exit(1)
    console.print(f"Warehouse: {db}   (inspect with: duckdb {db})")
