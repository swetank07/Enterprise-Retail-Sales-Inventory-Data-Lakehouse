import pandas as pd
from pathlib import Path

BASE = Path(__file__).resolve().parent.parent

PROCESSED = BASE / "data" / "processed"
SILVER = BASE / "data" / "silver"

SILVER.mkdir(parents=True, exist_ok=True)

# Load deduplicated data
sales = pd.read_csv(PROCESSED / "sales_deduplicated.csv")
inventory = pd.read_csv(PROCESSED / "inventory_deduplicated.csv")

# Standardize column names
sales.columns = sales.columns.str.strip()
inventory.columns = inventory.columns.str.strip()

# Convert sales date
sales["Transaction Date"] = pd.to_datetime(
    sales["Transaction Date"],
    errors="coerce"
)

# Convert inventory dates
for col in ["Start Date", "End Date"]:
    inventory[col] = pd.to_datetime(
        inventory[col],
        errors="coerce"
    )

# Convert return flag to integer
sales["Is Return"] = sales["Is Return"].astype("Int64")

# Create transaction type
sales["Transaction Type"] = sales["Is Return"].map({
    0: "SALE",
    1: "RETURN"
})

# Calculate net sales
sales["Net Sales Amount"] = sales["Sales Amount"]

# Inventory status
inventory["Stock Status"] = inventory["Stock Status"].astype("string").str.strip()

# Save Silver data
sales.to_csv(SILVER / "silver_sales.csv", index=False)
inventory.to_csv(SILVER / "silver_inventory.csv", index=False)

print("Silver transformation completed!")
print("Sales records:", len(sales))
print("Inventory records:", len(inventory))