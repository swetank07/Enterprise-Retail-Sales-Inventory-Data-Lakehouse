-- ==========================================
-- DATABRICKS SPARK SQL - GOLD ANALYTICS
-- Enterprise Retail Sales & Inventory Lakehouse
-- ==========================================

-- 1. MONTHLY SALES PERFORMANCE

SELECT
    YEAR(transaction_date) AS sales_year,
    MONTH(transaction_date) AS sales_month,
    ROUND(SUM(sales_amount), 2) AS total_sales,
    ROUND(SUM(cogs), 2) AS total_cogs,
    ROUND(SUM(sales_amount) - SUM(cogs), 2) AS sales_less_cogs
FROM sales
WHERE transaction_type = 'SALE'
GROUP BY
    YEAR(transaction_date),
    MONTH(transaction_date)
ORDER BY
    sales_year,
    sales_month;

    -- 2. MONTH-OVER-MONTH SALES GROWTH

WITH monthly_sales AS (
    SELECT
        YEAR(transaction_date) AS sales_year,
        MONTH(transaction_date) AS sales_month,
        SUM(sales_amount) AS total_sales
    FROM sales
    WHERE transaction_type = 'SALE'
    GROUP BY
        YEAR(transaction_date),
        MONTH(transaction_date)
),
sales_growth AS (
    SELECT
        sales_year,
        sales_month,
        total_sales,
        LAG(total_sales) OVER (
            ORDER BY sales_year, sales_month
        ) AS previous_month_sales
    FROM monthly_sales
)
SELECT
    sales_year,
    sales_month,
    ROUND(total_sales, 2) AS total_sales,
    ROUND(previous_month_sales, 2) AS previous_month_sales,
    ROUND(
        (total_sales - previous_month_sales)
        / previous_month_sales * 100, 2
    ) AS mom_growth_percentage
FROM sales_growth
ORDER BY sales_year, sales_month;

-- 3. TOP 10 PRODUCTS BY SALES

SELECT
    product_no,
    product_description,
    product_category,
    ROUND(SUM(sales_amount), 2) AS total_sales,
    SUM(qty_sold) AS total_quantity,
    COUNT(*) AS total_transactions
FROM sales
WHERE transaction_type = 'SALE'
GROUP BY
    product_no,
    product_description,
    product_category
ORDER BY total_sales DESC
LIMIT 10;

-- 4. STORE PERFORMANCE RANKING

SELECT
    store,
    ROUND(SUM(sales_amount), 2) AS total_sales,
    ROUND(SUM(cogs), 2) AS total_cogs,
    SUM(qty_sold) AS total_quantity,
    RANK() OVER (
        ORDER BY SUM(sales_amount) DESC
    ) AS sales_rank
FROM sales
WHERE transaction_type = 'SALE'
GROUP BY store
ORDER BY sales_rank;

-- 5. STORE-WISE RETURN RATE ANALYSIS

SELECT
    store,
    COUNT(*) AS total_transactions,
    SUM(CASE WHEN is_return = 1 THEN 1 ELSE 0 END)
        AS return_transactions,
    ROUND(
        SUM(CASE WHEN is_return = 1 THEN 1 ELSE 0 END)
        * 100.0 / COUNT(*), 2
    ) AS return_rate_percentage,
    ROUND(
        SUM(
            CASE WHEN is_return = 1
            THEN ABS(sales_amount) ELSE 0 END
        ), 2
    ) AS returned_sales_value
FROM sales
GROUP BY store
ORDER BY return_rate_percentage DESC;

-- 6. STORE-WISE INVENTORY VALUATION

SELECT
    store,
    COUNT(*) AS inventory_records,
    SUM(qty_on_hand) AS total_stock_quantity,
    ROUND(SUM(stocks_selling_amount), 2)
        AS stock_selling_value,
    ROUND(SUM(cost_of_stocks), 2)
        AS stock_cost_value,
    ROUND(
        SUM(stocks_selling_amount) - SUM(cost_of_stocks), 2
    ) AS stock_value_difference
FROM inventory
WHERE inventory_quality_status = 'VALID'
GROUP BY store
ORDER BY stock_selling_value DESC;