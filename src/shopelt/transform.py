"""Running dbt as a subprocess and reading its results as data.

Why a subprocess and not dbt's in-process Python runner: dbt-duckdb keeps its DuckDB
connection open after a run, and DuckDB refuses a second connection to the same file with a
different configuration inside one process. Ingestion (which opens the warehouse to write) and
dbt would then fail each other depending on the order they ran in. A child process releases
the file when it exits, which is also what makes "ingest, then transform" safe to run in one
orchestrated job.

Results come from dbt's own ``run_results.json`` (which models ran, which tests failed, with
what message), written to a throwaway directory so concurrent runs and the repo stay clean.

The warehouse path reaches dbt through ``SHOPELT_DB``, which the profile reads, so the same
project runs against a scratch database in tests and the real one in production.
"""

from __future__ import annotations

import json
import os
import subprocess
import sys
import tempfile
from dataclasses import dataclass, field
from pathlib import Path

DBT_DIR = Path(os.environ.get("SHOPELT_DBT_DIR", Path(__file__).resolve().parents[2] / "dbt"))
_ENTRY = "import sys; from dbt.cli.main import cli; sys.exit(cli())"


class DbtError(Exception):
    """dbt could not run at all (bad project, compilation error), as opposed to tests failing."""


@dataclass
class NodeResult:
    name: str
    kind: str  # model | seed | test
    status: str  # success | pass | fail | error | warn | skipped
    seconds: float
    message: str | None = None

    @property
    def ok(self) -> bool:
        return self.status in ("success", "pass")


@dataclass
class DbtRun:
    command: str
    success: bool
    nodes: list[NodeResult] = field(default_factory=list)

    @property
    def failed(self) -> list[NodeResult]:
        return [n for n in self.nodes if n.status in ("fail", "error")]

    @property
    def skipped(self) -> list[NodeResult]:
        return [n for n in self.nodes if n.status == "skipped"]

    def count(self, kind: str) -> int:
        return sum(1 for n in self.nodes if n.kind == kind)

    def summary(self) -> str:
        parts = [f"{self.count(k)} {k}s" for k in ("seed", "model", "test") if self.count(k)]
        verdict = "passed" if self.success else f"FAILED ({', '.join(n.name for n in self.failed)})"
        return f"dbt {self.command}: {', '.join(parts)} {verdict}"


def run_dbt(
    command: str,
    db_path: str | Path,
    *,
    full_refresh: bool = False,
    select: str | None = None,
    project_dir: Path = DBT_DIR,
    timeout: float = 900,
    target_path: Path | None = None,
) -> DbtRun:
    """Run ``dbt <command>`` (build, test, run, seed, parse) against ``db_path``.

    Artifacts (``run_results.json``, ``manifest.json``) go to a throwaway directory unless
    ``target_path`` is given, e.g. to keep the manifest that Dagster reads.
    """
    with tempfile.TemporaryDirectory(prefix="shopelt-dbt-") as tmp:
        scratch = str(target_path) if target_path else tmp
        Path(scratch).mkdir(parents=True, exist_ok=True)
        (Path(scratch) / "run_results.json").unlink(missing_ok=True)  # never read a stale one
        args = [
            sys.executable, "-c", _ENTRY,
            "--quiet", command,
            "--project-dir", str(project_dir),
            "--profiles-dir", str(project_dir),
            "--target-path", scratch,
            "--log-path", scratch,
        ]  # fmt: skip
        if full_refresh:
            args.append("--full-refresh")
        if select:
            args += ["--select", select]
        env = {**os.environ, "SHOPELT_DB": str(Path(db_path).resolve())}
        try:
            proc = subprocess.run(
                args, env=env, capture_output=True, text=True, timeout=timeout, check=False
            )
        except subprocess.TimeoutExpired as exc:
            raise DbtError(f"dbt {command} did not finish within {timeout:.0f}s") from exc

        results_file = Path(scratch) / "run_results.json"
        if not results_file.exists() and command == "parse" and proc.returncode == 0:
            return DbtRun(command, True)  # parse writes a manifest, not run results
        if not results_file.exists():
            tail = (proc.stdout + proc.stderr).strip()[-1500:]
            raise DbtError(f"dbt {command} could not run (exit {proc.returncode}):\n{tail}")
        raw = json.loads(results_file.read_text())

    nodes = [
        NodeResult(
            name=r["unique_id"].split(".")[2] if r["unique_id"].count(".") >= 2 else r["unique_id"],
            kind=r["unique_id"].split(".")[0],
            status=r["status"],
            seconds=round(r.get("execution_time") or 0.0, 3),
            message=r.get("message"),
        )
        for r in raw.get("results", [])
    ]
    return DbtRun(command, proc.returncode == 0, nodes)
