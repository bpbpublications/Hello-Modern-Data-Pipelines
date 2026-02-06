import psycopg2

conn = psycopg2.connect(
    host="localhost",
    database="retail",
    user="postgres",
    password="mysecurepassword"
)
cur = conn.cursor()

# Query the transaction table to verify the inserted record
cur.execute("SELECT * FROM transactions WHERE transaction_id = %s", ("tx1001",))
result = cur.fetchone()

if result:
    print("Inserted record:", result)
else:
    print("No data found.")

cur.close()
conn.close()
