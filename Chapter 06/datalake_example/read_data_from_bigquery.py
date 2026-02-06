from google.cloud import bigquery

client = bigquery.Client()

query = """
SELECT customer_id, SUM(amount) as total_spend
FROM `project_id.dataset.sales`
GROUP BY customer_id
ORDER BY total_spend DESC
LIMIT 10
"""

df = client.query(query).to_dataframe()
print(df)
