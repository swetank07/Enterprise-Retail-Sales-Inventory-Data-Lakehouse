
import subprocess
import sys
import os
from datetime import datetime

BASE_DIR = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))

scripts = [
    "data_quality.py",
    "business_validation.py",
    "return_analysis.py",
    "inventory_validation.py",
    "silver_transform.py",
    "gold_transform.py",
    "run_sql.py"
]

log_dir = os.path.join(BASE_DIR, "logs")
os.makedirs(log_dir, exist_ok=True)

log_path = os.path.join(
    log_dir,
    "pipeline_" + datetime.now().strftime("%Y%m%d_%H%M%S") + ".log"
)

print("=" * 55)
print("RETAIL DATA LAKEHOUSE PIPELINE")
print("=" * 55)

with open(log_path, "w", encoding="utf-8") as log:

    for script in scripts:
        script_path = os.path.join(BASE_DIR, "src", script)

        print(f"\nRunning: {script}")
        log.write(f"\nRunning: {script}\n")

        result = subprocess.run(
            [sys.executable, script_path],
            cwd=BASE_DIR,
            capture_output=True,
            text=True
        )

        log.write(result.stdout)
        log.write(result.stderr)

        if result.returncode != 0:
            print(f"FAILED: {script}")
            print(result.stderr)
            log.write(f"\nFAILED: {script}\n")
            sys.exit(1)

        print(f"SUCCESS: {script}")

print("\n" + "=" * 55)
print("PIPELINE COMPLETED SUCCESSFULLY")
print("Log file:", log_path)
print("=" * 55)
