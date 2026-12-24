import sqlite3
import pandas as pd

# Connect to the SQLite database
conn = sqlite3.connect("ads.db")

# Read the SQL table directly into a DataFrame
df = pd.read_sql_query("SELECT * FROM ad_orders", conn)

# Export the DataFrame to a CSV file
df.to_csv("output_file.csv", index=False)

# Close the connection
conn.close()