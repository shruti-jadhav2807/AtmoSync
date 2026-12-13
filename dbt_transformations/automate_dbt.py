"""Scheduled/automated dbt Core runner with structured logging and Windows Task Scheduler helper."""

from __future__ import annotations

import argparse
import json
import logging
import subprocess
import sys
from dataclasses import asdict, dataclass
from datetime import datetime, timezone
from pathlib import Path
from typing import Sequence

DBT_PROJECT_DIR = Path(__file__).resolve().parent
PROJECT_ROOT = DBT_PROJECT_DIR.parent
LOGS_DIR = DBT_PROJECT_DIR / "logs"
AUTOMATION_LOG_PATH = LOGS_DIR / "automation.log"
LAST_RUN_JSON_PATH = LOGS_DIR / "last_automation_run.json"


@dataclass(frozen=True)
class AutomationStepResult:
    command: list[str]
    returncode: int
    duration_seconds: float
    status: str


def build_dbt_steps(
    include_seed: bool = True,
    select: str | None = None,
    vars_json: str | None = None,
) -> list[list[str]]:
    """Construct the ordered dbt CLI subcommands for automated pipeline refreshes."""
    steps: list[list[str]] = []
    if include_seed:
        steps.append(["seed"])

    run_cmd = ["run"]
    test_cmd = ["test"]
    if select:
        run_cmd.extend(["--select", select])
        test_cmd.extend(["--select", select])
    if vars_json:
        run_cmd.extend(["--vars", vars_json])
        test_cmd.extend(["--vars", vars_json])

    steps.append(run_cmd)
    steps.append(test_cmd)
    return steps


def configure_logging(log_file: Path = AUTOMATION_LOG_PATH) -> logging.Logger:
    log_file.parent.mkdir(parents=True, exist_ok=True)
    logger = logging.getLogger("atmosync.dbt_automation")
    logger.setLevel(logging.INFO)
    logger.propagate = False
    for handler in list(logger.handlers):
        logger.removeHandler(handler)
        handler.close()
    fmt = logging.Formatter("%(asctime)s [%(levelname)s] %(message)s")
    file_handler = logging.FileHandler(log_file, encoding="utf-8")
    file_handler.setFormatter(fmt)
    stream_handler = logging.StreamHandler(sys.stdout)
    stream_handler.setFormatter(fmt)
    logger.addHandler(file_handler)
    logger.addHandler(stream_handler)
    return logger


def windows_scheduler_command(interval_hours: int = 1) -> str:
    """Return a ready-to-run Windows Task Scheduler (schtasks.exe) command."""
    python_exe = PROJECT_ROOT / ".venv-dbt" / "Scripts" / "python.exe"
    script_path = DBT_PROJECT_DIR / "automate_dbt.py"
    return (
        f'schtasks /Create /F /SC HOURLY /MO {interval_hours} '
        f'/TN "AtmoSync_dbt_Automation" '
        f'/TR "\\"{python_exe}\\" \\"{script_path}\\""'
    )


def run_automation(
    include_seed: bool = True,
    select: str | None = None,
    vars_json: str | None = None,
    dry_run: bool = False,
    log_file: Path = AUTOMATION_LOG_PATH,
    summary_path: Path = LAST_RUN_JSON_PATH,
) -> tuple[bool, list[AutomationStepResult]]:
    """Execute dbt seed -> run -> test cleanly via run_dbt.py and write audit artifacts."""
    logger = configure_logging(log_file)
    steps = build_dbt_steps(include_seed=include_seed, select=select, vars_json=vars_json)
    runner_script = DBT_PROJECT_DIR / "run_dbt.py"
    results: list[AutomationStepResult] = []
    started_at = datetime.now(timezone.utc)
    overall_ok = True

    try:
        logger.info("Starting AtmoSync dbt automation (steps=%s, dry_run=%s)", steps, dry_run)
        for step in steps:
            cmd = [sys.executable, str(runner_script), *step]
            t0 = datetime.now(timezone.utc)
            if dry_run:
                logger.info("[DRY RUN] Would execute: %s", " ".join(cmd))
                results.append(AutomationStepResult(command=cmd, returncode=0, duration_seconds=0.0, status="DRY_RUN"))
                continue

            proc = subprocess.run(cmd, cwd=str(PROJECT_ROOT), capture_output=True, text=True, check=False)
            duration = round((datetime.now(timezone.utc) - t0).total_seconds(), 2)
            if proc.stdout.strip():
                logger.info("Step %s stdout:\n%s", step[0], proc.stdout.strip())
            if proc.stderr.strip():
                logger.warning("Step %s stderr:\n%s", step[0], proc.stderr.strip())

            step_status = "SUCCESS" if proc.returncode == 0 else "FAILED"
            results.append(
                AutomationStepResult(
                    command=cmd,
                    returncode=proc.returncode,
                    duration_seconds=duration,
                    status=step_status,
                )
            )
            if proc.returncode != 0:
                overall_ok = False
                logger.error("dbt automation aborted on step %s (exit=%d)", step, proc.returncode)
                break

        summary = {
            "started_at_utc": started_at.isoformat(),
            "finished_at_utc": datetime.now(timezone.utc).isoformat(),
            "overall_status": "DRY_RUN" if dry_run else ("SUCCESS" if overall_ok else "FAILED"),
            "steps": [asdict(r) for r in results],
        }
        summary_path.parent.mkdir(parents=True, exist_ok=True)
        summary_path.write_text(json.dumps(summary, indent=2), encoding="utf-8")
        logger.info("Automation finished with status=%s (summary=%s)", summary["overall_status"], summary_path)
        return overall_ok, results
    finally:
        for handler in list(logger.handlers):
            logger.removeHandler(handler)
            handler.close()


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Automated dbt seed/run/test runner for AtmoSync.")
    parser.add_argument("--skip-seed", action="store_true", help="Skip dbt seed step")
    parser.add_argument("--select", default=None, help="Optional dbt --select selector")
    parser.add_argument("--vars", dest="vars_json", default=None, help="Optional JSON string passed to dbt --vars")
    parser.add_argument("--dry-run", action="store_true", help="Print steps and write dry-run audit without executing")
    parser.add_argument(
        "--print-scheduler-command",
        action="store_true",
        help="Print Windows Task Scheduler registration command and exit",
    )
    args = parser.parse_args(argv)

    if args.print_scheduler_command:
        print(windows_scheduler_command())
        return 0

    ok, _ = run_automation(
        include_seed=not args.skip_seed,
        select=args.select,
        vars_json=args.vars_json,
        dry_run=args.dry_run,
    )
    return 0 if ok else 1


if __name__ == "__main__":
    raise SystemExit(main())
