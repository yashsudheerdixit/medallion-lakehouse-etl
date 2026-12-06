-- Daily revenue & order health mart aggregated from Gold fact_orders.
-- View expected: gold_fact_orders

SELECT
    order_date,
    currency,
    order_status,
    COUNT(DISTINCT order_id) AS total_orders,
    COUNT(DISTINCT customer_id) AS unique_customers,
    SUM(quantity) AS total_units,
    CAST(SUM(total_amount) AS DECIMAL(16, 2)) AS gross_revenue,
    CAST(AVG(total_amount) AS DECIMAL(12, 2)) AS avg_order_value
FROM gold_fact_orders
GROUP BY order_date, currency, order_status
ORDER BY order_date ASC, currency ASC, gross_revenue DESC
