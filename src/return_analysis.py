import pandas as pd
from pathlib import Path

BASE = Path(__file__).resolve().parent.parent

sales = pd.read_csv(
    BASE / "data" / "processed" / "sales_deduplicated.csv"
)

# Identify returns
returns = sales[sales["Is Return"] == 1]
normal_sales = sales[sales["Is Return"] == 0]

# Validate transaction signs
negative_qty = sales["Qty Sold"] < 0
negative_sales = sales["Sales Amount"] < 0
negative_cogs = sales["Cogs"] < 0

results = {
    "Total Records": len(sales),
    "Normal Sales": len(normal_sales),
    "Return Records": len(returns),
    "Negative Quantity": int(negative_qty.sum()),
    "Negative Sales Amount": int(negative_sales.sum()),
    "Negative COGS": int(negative_cogs.sum()),
    "Missing Return Reasons": int(
        sales["Reason of Return"].isna().sum()
    ),
    "Return Records with Positive Amount": int(
        ((sales["Is Return"] == 1) &
         (sales["Sales Amount"] >= 0)).sum()
    )
}

print("\nRETURN ANALYSIS")
print("-" * 40)

for key, value in results.items():
    print(f"{key}: {value}")

print("\nReturn analysis completed!")