CREATE OR REFRESH MATERIALIZED VIEW customer_profitability AS
WITH posted_refunds AS (
  SELECT transaction_id, SUM(amount) AS refund_amount
  FROM ${silver_catalog}.${silver_schema}.refunds
  WHERE status = 'posted'
  GROUP BY transaction_id
),
customer_totals AS (
  SELECT
    transactions.customer_id,
    SUM(transactions.amount - COALESCE(posted_refunds.refund_amount, 0)) AS net_revenue
  FROM ${silver_catalog}.${silver_schema}.transactions AS transactions
  LEFT JOIN posted_refunds ON posted_refunds.transaction_id = transactions.transaction_id
  WHERE transactions.status = 'settled'
  GROUP BY transactions.customer_id
)
SELECT
  CAST(customers.customer_id AS BIGINT) AS customer_id,
  CAST(COALESCE(customer_totals.net_revenue, 0) AS DECIMAL(18,2)) AS lifetime_net_revenue
FROM ${silver_catalog}.${silver_schema}.customers AS customers
LEFT JOIN customer_totals ON customer_totals.customer_id = customers.customer_id;
