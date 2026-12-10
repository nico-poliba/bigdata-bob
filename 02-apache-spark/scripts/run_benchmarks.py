import argparse
import csv
import os
import subprocess
import sys
import time
from pathlib import Path


DEFAULT_DATASETS = [
    ("input_1", "US, GB, DE", 170.72),
    ("input_2", "US, GB, DE, CA, FR, RU", 353.59),
    ("input_3", "Tutte (10 Regioni)", 514.16),
]

FIELDNAMES = [
    "job",
    "dataset",
    "regions",
    "size_mb",
    "master",
    "elapsed_s",
    "returncode",
    "status",
    "summary",
]


def get_project_root() -> Path:
    # scripts/run_benchmark.py -> 02-apache-spark (o 02-hadoop-spark)
    return Path(__file__).resolve().parents[1]


def load_existing_rows(csv_path: Path) -> list[dict]:
    if not csv_path.is_file():
        return []
    with csv_path.open(mode="r", newline="", encoding="utf-8") as f:
        reader = csv.DictReader(f)
        return list(reader)


def save_rows_for_job(csv_path: Path, job: str, new_rows: list[dict]) -> None:
    csv_path.parent.mkdir(parents=True, exist_ok=True)
    existing = load_existing_rows(csv_path)
    # Rimuove solo le righe relative al job appena eseguito per evitare duplicati
    kept = [r for r in existing if r.get("job") != job]
    merged = kept + new_rows

    with csv_path.open(mode="w", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=FIELDNAMES, extrasaction="ignore")
        writer.writeheader()
        writer.writerows(merged)


def resolve_job_script(project_root: Path, job: str) -> Path:
    script_path = project_root / "src" / job / "main.py"
    if not script_path.is_file():
        raise FileNotFoundError(f"Script non trovato per {job}: {script_path}")
    return script_path


def run_single_benchmark(
    job_script: Path,
    job: str,
    dataset_name: str,
    input_path: str,
    master: str,
    output_base: Path | None,
) -> tuple[float, int, str]:
    cmd = [
        "spark-submit",
        "--master",
        master,
    ]
    if master == "yarn":
        cmd.extend(["--deploy-mode", "client"])

    cmd.extend([
        str(job_script),
        "--input",
        input_path,
    ])

    if output_base is not None:
        safe_master = master.replace("://", "_").replace("/", "_").replace("*", "all")
        out_dir = output_base / job / dataset_name / safe_master
        cmd.extend(["--output", str(out_dir)])

    start = time.perf_counter()
    proc = subprocess.run(cmd, capture_output=True, text=True)
    elapsed = time.perf_counter() - start

    stdout_lines = [line.strip() for line in (proc.stdout or "").splitlines() if line.strip()]
    stderr_lines = [line.strip() for line in (proc.stderr or "").splitlines() if line.strip()]

    if proc.returncode == 0:
        summary = " | ".join(stdout_lines[-3:]) if stdout_lines else "OK"
    else:
        summary = stderr_lines[-1] if stderr_lines else f"Exit code {proc.returncode}"

    return elapsed, proc.returncode, summary


def main():
    project_root = get_project_root()
    default_csv = project_root / "report" / "raw" / f"{os.environ.get('BENCH_JOB', 'job_2')}_results.csv"

    parser = argparse.ArgumentParser(description="Esegue i benchmark Spark invocando main.py del singolo job")
    parser.add_argument("--job", required=True, choices=["job_1", "job_2", "job_3"], help="Job da benchmarkare")
    parser.add_argument(
        "--data-dir",
        required=True,
        help="Cartella base contenente input_1, input_2, input_3 (es. /tmp/yt_subsets o hdfs:///user/runner/yt)",
    )
    parser.add_argument(
        "--masters",
        nargs="+",
        default=["local[*]", "spark://localhost:7077", "yarn"],
        help="Modalità Spark da testare",
    )
    parser.add_argument(
        "--out-csv",
        default=None,
        help="Percorso CSV di output (default: report/raw/<job>_results.csv)",
    )
    parser.add_argument(
        "--output-dir",
        default=None,
        help="Cartella opzionale dove salvare gli output dei job per ciascun run",
    )
    args = parser.parse_args()

    out_csv = Path(args.out_csv) if args.out_csv else (project_root / "report" / "raw" / f"{args.job}_results.csv")
    output_base = Path(args.output_dir) if args.output_dir else None
    job_script = resolve_job_script(project_root, args.job)

    collected_rows: list[dict] = []

    for ds_name, regions, size_mb in DEFAULT_DATASETS:
        if args.data_dir.startswith("hdfs://"):
            input_path = f"{args.data_dir.rstrip('/')}/{ds_name}"
        else:
            input_path = str(Path(args.data_dir) / ds_name)

        for master in args.masters:
            elapsed, rc, summary = run_single_benchmark(
                job_script=job_script,
                job=args.job,
                dataset_name=ds_name,
                input_path=input_path,
                master=master,
                output_base=output_base,
            )
            status = "OK" if rc == 0 else "ERROR"
            print(f"[{args.job} | {ds_name} | {master}] {status} in {elapsed:.3f} s -> {summary}")

            collected_rows.append(
                {
                    "job": args.job,
                    "dataset": ds_name,
                    "regions": regions,
                    "size_mb": f"{size_mb:.2f}",
                    "master": master,
                    "elapsed_s": f"{elapsed:.3f}",
                    "returncode": rc,
                    "status": status,
                    "summary": summary,
                }
            )

    save_rows_for_job(out_csv, args.job, collected_rows)
    print(f"Salvati {len(collected_rows)} risultati in {out_csv}")


if __name__ == "__main__":
    try:
        main()
    except Exception as exc:
        print(f"Errore durante l'esecuzione del benchmark: {exc}", file=sys.stderr)
        sys.exit(1)
