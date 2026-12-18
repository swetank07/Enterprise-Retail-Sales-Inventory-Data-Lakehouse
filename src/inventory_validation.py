
import pandas as pd
import os

BASE_DIR = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))

input_path = os.path.join(
    BASE_DIR, "data", "processed", "inventory_deduplicated.csv"
)

output_dir = os.path.join(
    BASE_DIR, "data", "quarantine"
)

os.makedirs(output_dir, exist_ok=True)

df = pd.read_csv(input_path)

# Rule 1: Negative stock quantity
negative_stock = df[df["Qty on hand"] < 0].copy()
negative_stock["Validation Rule"] = "Negative stock quantity"

# Rule 2: Negative quantity with positive stock cost
cost_exception = df[
    (df["Qty on hand"] < 0) &
    (df["Cost of Stocks"] > 0)
].copy()

cost_exception["Validation Rule"] = (
    "Negative quantity with positive stock cost"
)

# Combine exceptions without removing source records
exceptions = pd.concat(
    [negative_stock, cost_exception],
    ignore_index=True
).drop_duplicates(subset=df.columns.tolist())

output_path = os.path.join(
    output_dir, "inventory_validation_exceptions.csv"
)

exceptions.to_csv(output_path, index=False)

print("INVENTORY VALIDATION COMPLETED")
print("Negative stock records:", len(negative_stock))
print("Positive cost exceptions:", len(cost_exception))
print("Unique exception records:", len(exceptions))
print("Report saved:", output_path)
