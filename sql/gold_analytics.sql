-- ==========================================
-- RETAIL DATA LAKEHOUSE: GOLD ANALYTICS
-- Database: DuckDB
-- ==========================================

-- 1. MONTHLY SALES PERFORMANCE
SELECT
    "Month",
    total_transactions,
    gross_sales,
    return_amount,
    net_sales,
    total_cogs,
    ROUND(net_sales - total_cogs, 2) AS sales_less_cogs
FROM read_csv_auto('data/gold/gold_monthly_sales.csv')
ORDER BY "Month";


-- 2. MONTH-OVER-MONTH SALES GROWTH
WITH monthly AS (
    SELECT
        "Month",
        net_sales
    FROM read_csv_auto('data/gold/gold_monthly_sales.csv')
),
growth AS (
    SELECT
        "Month",
        net_sales,
        LAG(net_sales) OVER (ORDER BY "Month") AS previous_month_sales
    FROM monthly
)
SELECT
    "Month",
    net_sales,
    previous_month_sales,
    ROUND(
        100.0 * (net_sales - previous_month_sales)
        / NULLIF(ABS(previous_month_sales), 0),
        2
    ) AS mom_growth_percent
FROM growth
ORDER BY "Month";


-- 3. RETURN RATE ANALYSIS
SELECT
    SUM(total_transactions) AS total_transactions,
    SUM(gross_sales) AS gross_sales,
    SUM(return_amount) AS total_return_amount,
    SUM(net_sales) AS net_sales,
    ROUND(
        100.0 * SUM(return_amount)
        / NULLIF(SUM(gross_sales), 0),
        2
    ) AS return_percentage
FROM read_csv_auto('data/gold/gold_monthly_sales.csv');


-- 4. STORE PERFORMANCE RANKING
SELECT
    Store,
    transaction_count,
    net_sales,
    total_quantity,
    RANK() OVER (ORDER BY net_sales DESC) AS store_rank
FROM read_csv_auto('data/gold/gold_store_performance.csv')
ORDER BY store_rank;


-- 5. TOP 10 PRODUCTS BY NET SALES
SELECT
    "Product No",
    transaction_count,
    net_sales,
    total_quantity
FROM read_csv_auto('data/gold/gold_product_performance.csv')
ORDER BY net_sales DESC
LIMIT 10;


-- 6. TOP PRODUCTS BY QUANTITY SOLD
SELECT
    "Product No",
    total_quantity,
    net_sales,
    DENSE_RANK() OVER (
        ORDER BY total_quantity DESC
    ) AS quantity_rank
FROM read_csv_auto('data/gold/gold_product_performance.csv')
ORDER BY quantity_rank
LIMIT 10;


-- 7. STORE-WISE INVENTORY VALUATION
SELECT
    Store,
    total_stock_units,
    total_stock_selling_value,
    total_stock_cost,
    product_count
FROM read_csv_auto('data/gold/gold_inventory_summary.csv')
ORDER BY total_stock_cost DESC;


-- 8. INVENTORY VALUE AND COST DIFFERENCE
SELECT
    Store,
    total_stock_selling_value,
    total_stock_cost,
    ROUND(
        total_stock_selling_value - total_stock_cost,
        2
    ) AS potential_stock_value_difference
FROM read_csv_auto('data/gold/gold_inventory_summary.csv')
ORDER BY potential_stock_value_difference DESC;