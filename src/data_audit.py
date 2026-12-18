import pandas as pd
from pathlib import Path

# Project paths
BASE_DIR = Path(__file__).resolve().parent.parent
DATA_DIR = BASE_DIR / "data" / "raw"
REPORT_DIR = BASE_DIR / "docs" / "data_quality"

REPORT_DIR.mkdir(parents=True, exist_ok=True)

files = {
    "sales": DATA_DIR / "retail_sales_ml_apl.csv",
    "inventory": DATA_DIR / "retail_inventory_ml_apl.csv"
}

all_results = []

for name, file_path in files.items():

    print("\n" + "=" * 50)
    print(f"{name.upper()} DATA AUDIT")
    print("=" * 50)

    if not file_path.exists():
        raise FileNotFoundError(f"File not found: {file_path}")

    df = pd.read_csv(file_path)

    print("Rows:", len(df))
    print("Columns:", len(df.columns))
    print("Duplicate rows:", df.duplicated().sum())

    print("\nCOLUMN DATA TYPES")
    print(df.dtypes)

    print("\nNULL VALUES")
    print(df.isnull().sum())

    print("\nUNIQUE VALUES")
    for col in ["Store", "Product No", "Supplier"]:
        if col in df.columns:
            print(f"{col}: {df[col].nunique()}")

    # Data quality report
    for col in df.columns:
        all_results.append({
            "dataset": name,
            "column": col,
            "data_type": str(df[col].dtype),
            "null_count": int(df[col].isnull().sum()),
            "unique_values": int(df[col].nunique())
        })

    # Negative numeric values
    print("\nNEGATIVE NUMERIC VALUES")
    for col in df.select_dtypes(include="number").columns:
        count = int((df[col] < 0).sum())
        if count > 0:
            print(f"{col}: {count}")

    # Date validation
    date_columns = [
        col for col in df.columns
        if "Date" in col
    ]

    print("\nDATE VALIDATION")
    for col in date_columns:
        parsed = pd.to_datetime(df[col], errors="coerce")
        invalid = int(parsed.isna().sum())
        print(f"{col}: {invalid} unparseable values")

# Export profiling report
report = pd.DataFrame(all_results)
report.to_csv(
    REPORT_DIR / "column_profile.csv",
    index=False
)

print("\nAudit completed!")
print("Report saved in docs/data_quality/column_profile.csv")
