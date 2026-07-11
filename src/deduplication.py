from pyspark.sql.functions import col, row_number
from pyspark.sql.window import Window

def deduplicate_customers(df):
    window = Window.partitionBy("Email", "First Name", "Last Name").orderBy(col("Subscription Date").desc())
    df = df.withColumn("row_num", row_number().over(window))
    df = df.filter(col("row_num") == 1).drop("row_num")
    return df
