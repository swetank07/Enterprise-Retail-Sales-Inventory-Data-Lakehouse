import pandas as pd
from pathlib import Path

BASE = Path(__file__).resolve().parent.parent

SILVER = BASE / "data" / "silver"
GOLD = BASE / "data" / "gold"

GOLD.mkdir(parents=True, exist_ok=True)

sales = pd.read_csv(SILVER / "silver_sales.csv")
inventory = pd.read_csv(SILVER / "silver_inventory.csv")

# Convert dates
sales["Transaction Date"] = pd.to_datetime(
    sales["Transaction Date"]
)

# Sales summary
sales["Month"] = (
    sales["Transaction Date"].dt.to_period("M").astype(str)
)

monthly_sales = sales.groupby("Month").agg(
    total_transactions=("Sales Amount", "count"),
    gross_sales=("Sales Amount", lambda x: x[x > 0].sum()),
    return_amount=("Sales Amount", lambda x: -x[x < 0].sum()),
    net_sales=("Sales Amount", "sum"),
    total_cogs=("Cogs", "sum")
).reset_index()

# Store performance
store_performance = sales.groupby("Store").agg(
    transaction_count=("Sales Amount", "count"),
    net_sales=("Sales Amount", "sum"),
    total_quantity=("Qty Sold", "sum")
).reset_index()

# Product performance
product_performance = sales.groupby("Product No").agg(
    transaction_count=("Sales Amount", "count"),
    net_sales=("Sales Amount", "sum"),
    total_quantity=("Qty Sold", "sum")
).reset_index()

# Inventory summary
inventory_summary = inventory.groupby("Store").agg(
    total_stock_units=("Qty on hand", "sum"),
    total_stock_selling_value=("Stocks Selling Amount", "sum"),
    total_stock_cost=("Cost of Stocks", "sum"),
    product_count=("Product No", "nunique")
).reset_index()

# Save Gold tables
monthly_sales.to_csv(GOLD / "gold_monthly_sales.csv", index=False)
store_performance.to_csv(GOLD / "gold_store_performance.csv", index=False)
product_performance.to_csv(GOLD / "gold_product_performance.csv", index=False)
inventory_summary.to_csv(GOLD / "gold_inventory_summary.csv", index=False)

print("Gold layer completed!")
print("Monthly sales rows:", len(monthly_sales))
print("Store rows:", len(store_performance))
print("Product rows:", len(product_performance))
print("Inventory store rows:", len(inventory_summary))