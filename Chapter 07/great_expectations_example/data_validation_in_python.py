import great_expectations as ge

# Load dataset
df = ge.read_csv("./data/raw/user_data.csv")

# Create expectations
df.expect_column_values_to_not_be_null("email")
df.expect_column_values_to_match_strftime_format("signup_date", "%Y-%m-%d %H:%M:%S")

# Validate expectations
results = df.validate()
print(results)