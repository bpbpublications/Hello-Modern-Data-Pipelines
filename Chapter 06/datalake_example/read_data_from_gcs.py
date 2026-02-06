from google.cloud import storage
import pandas as pd
import io

# Initialize GCS client
client = storage.Client()
bucket_name = 'my-data-lake'
prefix = 'bronze/sales_data/'

# List files in the given GCS prefix
bucket = client.bucket(bucket_name)
blobs = bucket.list_blobs(prefix=prefix)
files = [blob.name for blob in blobs if blob.name.endswith('.json')]
print("Available JSON files:", files)

# Read a JSON file into a DataFrame
blob = bucket.blob(files[0])
data = blob.download_as_bytes()
df = pd.read_json(io.BytesIO(data), lines=True)
print(df.head())