
import subprocess
import sys
from pathlib import Path
from datetime import datetime

# 1. Find project root directory
PROJECT_ROOT = Path(__file__).resolve().parent.parent

# 2. Create log directory
LOG_DIR = PROJECT_ROOT / "reports" / "pipeline_logs"
LOG_DIR.mkdir(parents=True, exist_ok=True)

LOG_FILE = LOG_DIR / "pipeline_run.log"

# 3. List all missions in execution order
MISSIONS = [
    "mission1_ingestion.py",
    "mission2_data_quality.py",
    "mission3_integration.py",
    "mission4_transformations.py",
    "mission5_window_functions.py",
    "mission6_parquet_storage.py",
    "mission7_performance_optimization.py",
    "mission8_reconciliation.py"
]

print("\n========================================")
print("       QUICKCART AUTOMATED PIPELINE")
print("========================================")

start_time = datetime.now()

print("Pipeline started:", start_time.strftime("%Y-%m-%d %H:%M:%S"))
print("Project directory:", PROJECT_ROOT)

# 4. Execute missions one by one
with LOG_FILE.open("a", encoding="utf-8") as log:

    log.write("\n\n========================================\n")
    log.write(f"PIPELINE RUN: {start_time}\n")
    log.write("========================================\n")

    for number, mission in enumerate(MISSIONS, start=1):

        script_path = PROJECT_ROOT / "src" / mission

        print(f"\n[{number}/8] Running {mission}...")

        log.write(f"\nSTARTING: {mission}\n")
        log.flush()

        if not script_path.exists():
            print("ERROR: Mission file not found:", script_path)
            log.write(f"ERROR: File not found: {script_path}\n")
            raise SystemExit(1)

        result = subprocess.run(
            [sys.executable, str(script_path)],
            cwd=str(PROJECT_ROOT),
            stdout=log,
            stderr=subprocess.STDOUT,
            text=True
        )

        if result.returncode != 0:
            print(f"FAILED: {mission}")
            print("Check the log file for details:", LOG_FILE)

            log.write(f"FAILED: {mission}\n")
            raise SystemExit(result.returncode)

        print(f"SUCCESS: {mission}")
        log.write(f"SUCCESS: {mission}\n")
        log.flush()

# 5. Calculate total execution time
end_time = datetime.now()
duration = end_time - start_time

print("\n========================================")
print("       PIPELINE EXECUTION SUMMARY")
print("========================================")

print("Total missions executed:", len(MISSIONS))
print("Successful missions:", len(MISSIONS))
print("Failed missions: 0")
print("Start time:", start_time)
print("End time:", end_time)
print("Total duration:", duration)

print("\nPipeline log saved at:")
print(LOG_FILE)

with LOG_FILE.open("a", encoding="utf-8") as log:
    log.write("\nPIPELINE COMPLETED SUCCESSFULLY\n")
    log.write(f"End time: {end_time}\n")
    log.write(f"Duration: {duration}\n")

print("\nMISSION 9 COMPLETED SUCCESSFULLY")
