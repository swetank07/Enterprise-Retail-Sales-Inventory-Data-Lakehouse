import pandas as pd
from pathlib import Path

BASE = Path(__file__).resolve().parent.parent
DATA = BASE / "data" / "processed"
REPORT = BASE / "docs" / "data_quality"

REPORT.mkdir(parents=True, exist_ok=True)

sales = pd.read_csv(DATA / "sales_deduplicated.csv")
inventory = pd.read_csv(DATA / "inventory_deduplicated.csv")

results = []

def add_check(dataset, rule, count):
    results.append({
        "dataset": dataset,
        "validation_rule": rule,
        "failed_records": int(count)
    })

# Sales checks
for col in ["Quantity Sold", "Sales Amount", "COGS"]:
    if col in sales.columns:
        add_check(
            "sales",
            f"Negative values in {col}",
            (sales[col] < 0).sum()
        )

# Inventory checks
for col in ["Quantity on Hand", "Stock Value", "Unit Cost"]:
    if col in inventory.columns:
        add_check(
            "inventory",
            f"Negative values in {col}",
            (inventory[col] < 0).sum()
        )

# Missing business keys
for dataset_name, df in [
    ("sales", sales),
    ("inventory", inventory)
]:
    for col in ["Product No", "Store"]:
        if col in df.columns:
            add_check(
                dataset_name,
                f"Missing {col}",
                df[col].isna().sum()
            )

# Date validation
for dataset_name, df in [
    ("sales", sales),
    ("inventory", inventory)
]:
    for col in df.columns:
        if "Date" in col:
            parsed = pd.to_datetime(df[col], errors="coerce")
            invalid = parsed.isna() & df[col].notna()
            add_check(
                dataset_name,
                f"Invalid date in {col}",
                invalid.sum()
            )

report = pd.DataFrame(results)
report.to_csv(
    REPORT / "business_validation_report.csv",
    index=False
)

print("\nBUSINESS VALIDATION REPORT")
print(report.to_string(index=False))
print("\nValidation report saved successfully!")