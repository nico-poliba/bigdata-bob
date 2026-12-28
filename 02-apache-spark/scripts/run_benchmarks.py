import argparse
import csv
import os
import shutil
import socket
import subprocess
import sys
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path
from urllib.parse import urlparse
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError

DATE_FORMAT = "%d/%m/%y"
TIMESTAMP_FORMAT = "%d/%m/%y %H:%M:%S"

DEFAULT_MODES = [
    ("local", "local[*]"),
    ("standalone", os.environ.get("SPARK_MASTER_URL", "spark://localhost:7077")),
    ("yarn", "yarn"),
]

DEFAULT_INPUTS = ["input_1", "input_2", "input_3"]

JAVA17_OPENS = (
    "--add-opens=java.base/java.lang=ALL-UNNAMED "
    "--add-opens=java.base/java.nio=ALL-UNNAMED "
    "--add-opens=java.base/sun.nio.ch=ALL-UNNAMED "
    "--add-opens=java.base/java.util=ALL-UNNAMED"
)

FIELDNAMES = [
    "run_date",
    "run_timestamp",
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


def get_europe_rome_now() -> datetime:
    try:
        return datetime.now(ZoneInfo("Europe/Rome"))
    except ZoneInfoNotFoundError:
        utc_now = datetime.now(timezone.utc)
        offset = timedelta(hours=2 if 3 <= utc_now.month <= 10 else 1)
        return utc_now.astimezone(timezone(offset))


def normalize_date_str(value: str | None) -> str:
    if not value:
        return ""
    s = value.strip()
    for fmt in (DATE_FORMAT, "%Y-%m-%d", "%d %m %y", "%d-%m-%Y"):
        try:
            return datetime.strptime(s, fmt).strftime(DATE_FORMAT)
        except ValueError:
            continue
    return s


def is_tcp_reachable(master_url: str, timeout_sec: float = 2.0) -> bool:
    parsed = urlparse(master_url)
    host = parsed.hostname
    port = parsed.port
    if not host or not port:
        return False
    try:
        with socket.create_connection((host, port), timeout=timeout_sec):
            return True
    except OSError:
        return False


def is_mode_available(mode: str, master: str, check_standalone_tcp: bool = True) -> tuple[bool, str]:
    if shutil.which("spark-submit") is None:
        return False, "spark-submit not found in PATH"

    if mode == "yarn":
        hadoop_conf = os.environ.get("HADOOP_CONF_DIR") or os.environ.get("YARN_CONF_DIR")
        if not hadoop_conf or not Path(hadoop_conf).exists():
            return False, "HADOOP_CONF_DIR/YARN_CONF_DIR not configured"

    if mode == "standalone" and check_standalone_tcp:
        if not is_tcp_reachable(master):
            return False, f"Spark Standalone master unreachable at {master}"

    return True, ""


def load_existing_rows(csv_path: Path) -> list[dict]:
    if not csv_path.exists():
        return []
    raw_text = csv_path.read_text(encoding="utf-8")
    if not raw_text.strip():
        return []

    first_line = raw_text.splitlines()[0]
    delimiter = "\t" if ("\t" in first_line and "," not in first_line) else ","

    with csv_path.open("r", newline="", encoding="utf-8") as f:
        rows = list(csv.DictReader(f, delimiter=delimiter))

    cleaned: list[dict] = []
    for r in rows:
        if not (r.get("input_subset") or "").strip():
            continue
        row = {k: (r.get(k) or "") for k in FIELDNAMES}
        row["run_date"] = normalize_date_str(row.get("run_date"))
        cleaned.append(row)
    return cleaned


def write_rows_atomic(csv_path: Path, rows: list[dict]) -> None:
    csv_path.parent.mkdir(parents=True, exist_ok=True)
    tmp_path = csv_path.with_suffix(csv_path.suffix + ".tmp")
    with tmp_path.open("w", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=FIELDNAMES)
        writer.writeheader()
        for r in rows:
            writer.writerow({k: r.get(k, "") for k in FIELDNAMES})
    tmp_path.replace(csv_path)


def extract_error_summary(stderr: str, stdout: str = "", max_len: int = 500) -> str:
    combined = (stderr or "") + "\n" + (stdout or "")
    lines = [ln.strip() for ln in combined.splitlines() if ln.strip()]
    if not lines:
        return ""

    meaningful = [
        ln for ln in lines
        if " INFO " not in ln
        and "WARN " not in ln
        and "DEBUG " not in ln
        and "jdk.incubator.vector" not in ln
    ]
    pool = meaningful if meaningful else lines

    error_lines = [
        ln for ln in pool
        if any(tok in ln for tok in ("ERROR", "Exception", "Caused by:", "FAILED", "Traceback", "Error:"))
    ]
    chosen = error_lines[-5:] if error_lines else pool[-5:]
    return " | ".join(chosen)[:max_len]


def resolve_input_arg(mode: str, subset_name: str, data_dir: Path, yarn_data_dir: str | None) -> str:
    if mode == "yarn" and yarn_data_dir:
        base = yarn_data_dir.rstrip("/")
        return f"{base}/{subset_name}"
    return str(data_dir / subset_name)


def build_subprocess_env(mode: str) -> dict[str, str]:
    env = os.environ.copy()
    env.setdefault("TZ", "Europe/Rome")
    if mode in ("local", "standalone"):
        env.pop("HADOOP_CONF_DIR", None)
        env.pop("YARN_CONF_DIR", None)
    return env


def build_spark_submit_cmd(
    script_path: Path,
    mode: str,
    master: str,
    input_arg: str,
    yarn_deploy_mode: str,
    yarn_queue: str | None,
    yarn_num_executors: int | None,
    yarn_executor_memory: str | None,
    yarn_driver_memory: str | None,
    isolate_local_fs: bool,
) -> list[str]:
    cmd = ["spark-submit", "--master", master]

    if mode in ("local", "standalone") and isolate_local_fs:
        cmd.extend(["--conf", "spark.hadoop.fs.defaultFS=file:///"])

    if mode == "yarn":
        cmd.extend(["--deploy-mode", yarn_deploy_mode])
        cmd.extend([
            "--conf", f"spark.driver.extraJavaOptions={JAVA17_OPENS}",
            "--conf", f"spark.executor.extraJavaOptions={JAVA17_OPENS}",
            "--conf", f"spark.yarn.appMasterEnv.JAVA_TOOL_OPTIONS={JAVA17_OPENS}",
        ])
        if yarn_queue:
            cmd.extend(["--queue", yarn_queue])
        if yarn_num_executors is not None:
            cmd.extend(["--num-executors", str(yarn_num_executors)])
        if yarn_executor_memory:
            cmd.extend(["--executor-memory", yarn_executor_memory])
        if yarn_driver_memory:
            cmd.extend(["--driver-memory", yarn_driver_memory])

    cmd.extend([str(script_path), "--input", input_arg])
    return cmd


def run_one(
    repo_root: Path,
    now_eu: datetime,
    effective_date: str,
    job: str,
    script_name: str,
    subset_name: str,
    input_arg: str,
    mode: str,
    master: str,
    log_dir: Path,
    check_standalone_tcp: bool,
    yarn_deploy_mode: str,
    yarn_queue: str | None,
    yarn_num_executors: int | None,
    yarn_executor_memory: str | None,
    yarn_driver_memory: str | None,
    isolate_local_fs: bool,
) -> dict:
    run_timestamp = now_eu.strftime(TIMESTAMP_FORMAT)

    script_path = repo_root / "02-apache-spark" / "src" / job / script_name
    log_dir.mkdir(parents=True, exist_ok=True)
    log_file = log_dir / f"{job}_{subset_name}_{mode}.log"
    rel_log = str(log_file.relative_to(repo_root)) if log_file.is_relative_to(repo_root) else str(log_file)

    if not script_path.exists():
        reason = f"Script not found: {script_path}"
        log_file.write_text(f"TIMESTAMP: {run_timestamp}\nERROR: {reason}\n", encoding="utf-8")
        return {
            "run_date": effective_date,
            "run_timestamp": run_timestamp,
            "job": job,
            "input_subset": subset_name,
            "mode": mode,
            "master": master,
            "status": "ERROR",
            "duration_sec": "0.000",
            "return_code": "1",
            "log_file": rel_log,
            "error_summary": reason,
        }

    available, reason = is_mode_available(mode, master, check_standalone_tcp=check_standalone_tcp)
    if not available:
        log_file.write_text(
            f"TIMESTAMP: {run_timestamp}\nSKIPPED: {reason}\n",
            encoding="utf-8",
        )
        print(f"[{job} | {subset_name} | {mode}] SKIPPED: {reason}", flush=True)
        return {
            "run_date": effective_date,
            "run_timestamp": run_timestamp,
            "job": job,
            "input_subset": subset_name,
            "mode": mode,
            "master": master,
            "status": "SKIPPED",
            "duration_sec": "0.000",
            "return_code": "",
            "log_file": rel_log,
            "error_summary": reason,
        }

    cmd = build_spark_submit_cmd(
        script_path=script_path,
        mode=mode,
        master=master,
        input_arg=input_arg,
        yarn_deploy_mode=yarn_deploy_mode,
        yarn_queue=yarn_queue,
        yarn_num_executors=yarn_num_executors,
        yarn_executor_memory=yarn_executor_memory,
        yarn_driver_memory=yarn_driver_memory,
        isolate_local_fs=isolate_local_fs,
    )
    env = build_subprocess_env(mode)

    print(f"[{job} | {subset_name} | {mode}] START: {' '.join(cmd)}", flush=True)
    t0 = time.perf_counter()
    proc = subprocess.run(cmd, capture_output=True, text=True, env=env)
    elapsed = time.perf_counter() - t0

    log_file.write_text(
        f"TIMESTAMP: {run_timestamp}\n"
        f"INPUT: {input_arg}\n"
        f"CMD: {' '.join(cmd)}\n"
        f"RC: {proc.returncode}\n\n"
        f"--- STDOUT ---\n{proc.stdout}\n\n"
        f"--- STDERR ---\n{proc.stderr}\n",
        encoding="utf-8",
    )

    summary = "" if proc.returncode == 0 else extract_error_summary(proc.stderr, proc.stdout)
    status = "OK" if proc.returncode == 0 else "ERROR"
    print(f"[{job} | {subset_name} | {mode}] {status} in {elapsed:.3f}s (rc={proc.returncode})", flush=True)
    if proc.returncode != 0 and summary:
        print(f"  ERROR SUMMARY: {summary}", flush=True)

    return {
        "run_date": effective_date,
        "run_timestamp": run_timestamp,
        "job": job,
        "input_subset": subset_name,
        "mode": mode,
        "master": master,
        "status": status,
        "duration_sec": f"{elapsed:.3f}",
        "return_code": str(proc.returncode),
        "log_file": rel_log,
        "error_summary": summary,
    }


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--job", required=True, choices=["job_1", "job_2", "job_3"])
    parser.add_argument("--script-name", default="main.py", help="Nome file entry point (default: main.py)")
    parser.add_argument("--data-dir", required=True)
    parser.add_argument("--out-csv", required=True)
    parser.add_argument("--inputs", nargs="+", default=DEFAULT_INPUTS)
    parser.add_argument(
        "--modes",
        nargs="+",
        choices=["local", "standalone", "yarn"],
        default=["local", "standalone", "yarn"],
    )
    parser.add_argument("--allow-skip", action="store_true")
    parser.add_argument("--fail-on-error", action="store_true")
    parser.add_argument("--no-standalone-check", action="store_true")
    parser.add_argument("--no-isolate-local-fs", action="store_true")
    parser.add_argument("--yarn-data-dir", default=os.environ.get("HDFS_DATA_DIR"))
    parser.add_argument("--yarn-deploy-mode", choices=["client", "cluster"], default="client")
    parser.add_argument("--yarn-queue", default=os.environ.get("YARN_QUEUE"))
    parser.add_argument("--yarn-num-executors", type=int, default=None)
    parser.add_argument("--yarn-executor-memory", default=None)
    parser.add_argument("--yarn-driver-memory", default=None)
    parser.add_argument("--run-date", default=None)
    parser.add_argument("--keep-history", action="store_true")
    args = parser.parse_args()

    now_eu = get_europe_rome_now()
    effective_date = normalize_date_str(args.run_date) if args.run_date else now_eu.strftime(DATE_FORMAT)

    repo_root = Path(__file__).resolve().parents[2]
    data_dir = Path(args.data_dir)
    out_csv = repo_root / args.out_csv if not Path(args.out_csv).is_absolute() else Path(args.out_csv)
    log_dir = out_csv.parent / "logs"

    mode_map = dict(DEFAULT_MODES)
    new_rows: list[dict] = []
    keys_to_replace: set[tuple] = set()

    for subset_name in args.inputs:
        for mode in args.modes:
            master = mode_map[mode]
            current_input_arg = resolve_input_arg(mode, subset_name, data_dir, args.yarn_data_dir)
            key = (effective_date, args.job, subset_name, mode) if args.keep_history else (args.job, subset_name, mode)
            keys_to_replace.add(key)

            row = run_one(
                repo_root=repo_root,
                now_eu=get_europe_rome_now(),
                effective_date=effective_date,
                job=args.job,
                script_name=args.script_name,
                subset_name=subset_name,
                input_arg=current_input_arg,
                mode=mode,
                master=master,
                log_dir=log_dir,
                check_standalone_tcp=not args.no_standalone_check,
                yarn_deploy_mode=args.yarn_deploy_mode,
                yarn_queue=args.yarn_queue,
                yarn_num_executors=args.yarn_num_executors,
                yarn_executor_memory=args.yarn_executor_memory,
                yarn_driver_memory=args.yarn_driver_memory,
                isolate_local_fs=not args.no_isolate_local_fs,
            )
            if row["status"] == "SKIPPED" and not args.allow_skip:
                row["status"] = "ERROR"
            new_rows.append(row)

    existing = load_existing_rows(out_csv)
    kept = [
        r for r in existing
        if (
            (normalize_date_str(r.get("run_date")), r.get("job"), r.get("input_subset"), r.get("mode"))
            if args.keep_history
            else (r.get("job"), r.get("input_subset"), r.get("mode"))
        ) not in keys_to_replace
    ]
    write_rows_atomic(out_csv, kept + new_rows)

    failed = [r for r in new_rows if r["status"] != "OK"]
    if args.fail_on_error and failed:
        print(f"Benchmark completato con {len(failed)} esecuzioni non riuscite.", file=sys.stderr)
        sys.exit(1)


if __name__ == "__main__":
    main()