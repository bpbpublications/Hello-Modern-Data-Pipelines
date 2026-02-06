import psycopg2

conn = psycopg2.connect(
    host="localhost",
    database="retail",
    user="postgres",
    password="mysecurepassword"
)
cur = conn.cursor()

cur.execute("""
    INSERT INTO transactions (transaction_id, customer_id, amount)
    VALUES (%s, %s, %s)
""", ("tx1001", "cust42", 99.95))

conn.commit()
cur.close()
conn.close()
