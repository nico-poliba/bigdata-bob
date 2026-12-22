import argparse
import csv
import os
import shutil
import subprocess
import time
from pathlib import Path

DEFAULT_MODES = [
    ("local", "local[*]"),
    ("standalone", "spark://localhost:7077"),
    ("yarn", "yarn"),
]

DEFAULT_INPUTS = ["input_1", "input_2", "input_3"]

FIELDNAMES = [
    "job",
    "input_subset",
    "mode",
    "master",
    "status",
    "duration_sec",
    "return_code",
    "log_file",
    "error_summary",
]


def is_mode_available(mode: str, master: str) -> tuple[bool, str]:
    if shutil.which("spark-submit") is None:
        return False, "spark-submit not found in PATH"
    if mode == "yarn":
        hadoop_conf = os.environ.get("HADOOP_CONF_DIR") or os.environ.get("YARN_CONF_DIR")
        if not hadoop_conf or not Path(hadoop_conf).exists():
            return False, "HADOOP_CONF_DIR/YARN_CONF_DIR not configured"
    return True, ""


def load_existing_rows(csv_path: Path) -> list[dict]:
    if not csv_path.exists():
        return []
    with csv_path.open("r", newline="", encoding="utf-8") as f:
        return list(csv.DictReader(f))


def write_rows_atomic(csv_path: Path, rows: list[dict]) -> None:
    csv_path.parent.mkdir(parents=True, exist_ok=True)
    tmp_path = csv_path.with_suffix(csv_path.suffix + ".tmp")
    with tmp_path.open("w", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=FIELDNAMES)
        writer.writeheader()
        for r in rows:
            writer.writerow({k: r.get(k, "") for k in FIELDNAMES})
    tmp_path.replace(csv_path)


def run_one(repo_root: Path, job: str, input_path: Path, mode: str, master: str, log_dir: Path) -> dict:
    script_path = repo_root / "02-apache-spark" / "src" / job / "main.py"
    log_dir.mkdir(parents=True, exist_ok=True)
    log_file = log_dir / f"{job}_{input_path.name}_{mode}.log"

    available, reason = is_mode_available(mode, master)
    if not available:
        log_file.write_text(f"SKIPPED: {reason}\n", encoding="utf-8")
        return {
            "job": job,
            "input_subset": input_path.name,
            "mode": mode,
            "master": master,
            "status": "SKIPPED",
            "duration_sec": "0.000",
            "return_code": "",
            "log_file": str(log_file.relative_to(repo_root)),
            "error_summary": reason,
        }

    cmd = [
        "spark-submit",
        "--master",
        master,
        str(script_path),
        "--input",
        str(input_path),
    ]

    t0 = time.perf_counter()
    proc = subprocess.run(cmd, capture_output=True, text=True)
    elapsed = time.perf_counter() - t0

    log_file.write_text(
        f"CMD: {' '.join(cmd)}\nRC: {proc.returncode}\n\n--- STDOUT ---\n{proc.stdout}\n\n--- STDERR ---\n{proc.stderr}\n",
        encoding="utf-8",
    )

    stderr_lines = [ln.strip() for ln in proc.stderr.splitlines() if ln.strip()]
    summary = " | ".join(stderr_lines[-5:]) if stderr_lines else ""

    return {
        "job": job,
        "input_subset": input_path.name,
        "mode": mode,
        "master": master,
        "status": "OK" if proc.returncode == 0 else "ERROR",
        "duration_sec": f"{elapsed:.3f}",
        "return_code": str(proc.returncode),
        "log_file": str(log_file.relative_to(repo_root)),
        "error_summary": "" if proc.returncode == 0 else summary[:500],
    }


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--job", required=True, choices=["job_1", "job_2", "job_3"])
    parser.add_argument("--data-dir", required=True)
    parser.add_argument("--out-csv", required=True)
    parser.add_argument("--inputs", nargs="+", default=DEFAULT_INPUTS)
    parser.add_argument("--modes", nargs="+", choices=["local", "standalone", "yarn"], default=["local", "standalone", "yarn"])
    parser.add_argument("--allow-skip", action="store_true", help="Segna SKIPPED invece di ERROR quando modalità non configurata")
    args = parser.parse_args()

    repo_root = Path(__file__).resolve().parents[2]
    data_dir = Path(args.data_dir)
    out_csv = repo_root / args.out_csv if not Path(args.out_csv).is_absolute() else Path(args.out_csv)
    log_dir = out_csv.parent / "logs"

    mode_map = dict(DEFAULT_MODES)
    new_rows = []
    keys_to_replace = set()

    for inp in args.inputs:
        input_path = data_dir / inp
        for mode in args.modes:
            master = mode_map[mode]
            keys_to_replace.add((args.job, inp, mode))
            row = run_one(repo_root, args.job, input_path, mode, master, log_dir)
            if row["status"] == "SKIPPED" and not args.allow_skip:
                row["status"] = "ERROR"
            new_rows.append(row)

    existing = load_existing_rows(out_csv)
    kept = [
        r for r in existing
        if (r.get("job"), r.get("input_subset"), r.get("mode")) not in keys_to_replace
    ]
    write_rows_atomic(out_csv, kept + new_rows)


if __name__ == "__main__":
    main()
