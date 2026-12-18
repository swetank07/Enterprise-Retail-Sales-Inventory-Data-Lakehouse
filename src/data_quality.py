import pandas as pd
from pathlib import Path

BASE_DIR = Path(__file__).resolve().parent.parent

RAW = BASE_DIR / "data" / "raw"
PROCESSED = BASE_DIR / "data" / "processed"
QUARANTINE = BASE_DIR / "data" / "quarantine"

PROCESSED.mkdir(parents=True, exist_ok=True)
QUARANTINE.mkdir(parents=True, exist_ok=True)

datasets = {
    "sales": RAW / "retail_sales_ml_apl.csv",
    "inventory": RAW / "retail_inventory_ml_apl.csv"
}

for name, path in datasets.items():

    print(f"\nProcessing {name}...")

    df = pd.read_csv(path)
    input_rows = len(df)

    duplicates = df[df.duplicated(keep="first")].copy()
    df = df.drop_duplicates(keep="first").copy()

    missing_rows = df[df.isnull().any(axis=1)].copy()

    duplicates.to_csv(
        QUARANTINE / f"{name}_duplicates.csv",
        index=False
    )

    missing_rows.to_csv(
        QUARANTINE / f"{name}_missing_values.csv",
        index=False
    )

    summary = {
        "dataset": name,
        "input_rows": input_rows,
        "duplicate_rows": len(duplicates),
        "missing_rows": len(missing_rows),
        "output_rows": len(df)
    }

    print(summary)

    df.to_csv(
        PROCESSED / f"{name}_deduplicated.csv",
        index=False
    )

print("\nInitial quality processing completed!")