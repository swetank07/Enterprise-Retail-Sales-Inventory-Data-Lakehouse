import duckdb
import os

BASE_DIR = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))

sql_path = os.path.join(BASE_DIR, "sql", "gold_analytics.sql")
db_path = os.path.join(BASE_DIR, "retail_analytics.duckdb")
reports_dir = os.path.join(BASE_DIR, "data", "gold", "reports")

os.makedirs(reports_dir, exist_ok=True)

con = duckdb.connect(db_path)

with open(sql_path, "r", encoding="utf-8") as file:
    sql_code = file.read()

queries = [
    query.strip()
    for query in sql_code.split(";")
    if query.strip()
]

report_names = [
    "monthly_sales_analysis",
    "monthly_sales_growth",
    "return_analysis",
    "store_performance_ranking",
    "top_10_products",
    "top_products_by_quantity",
    "inventory_valuation",
    "inventory_value_difference"
]

for i, query in enumerate(queries):
    print(f"\n========== QUERY {i + 1} ==========")

    try:
        result = con.execute(query)
        df = result.fetchdf()

        print(df.to_string(index=False))

        if i < len(report_names):
            output_path = os.path.join(
                reports_dir,
                report_names[i] + ".csv"
            )
            df.to_csv(output_path, index=False)
            print("Report saved:", output_path)

    except Exception as error:
        print("ERROR:", error)

con.close()

print("\nGold Analytics Reports Export Finished!")