# parquet_viewer.py
import pandas as pd
from pyspark.sql import SparkSession

# Parquet dosya yolu
parquet_path = "output/customers_parquet"

print("📌 Pandas ile Parquet okuma ve görüntüleme:")
try:
    df_pd = pd.read_parquet(parquet_path)
    print("✅ Başarılı! İlk 10 satır:")
    print(df_pd.head(10))
    print("\nℹ️ Kolon bilgileri:")
    print(df_pd.info())
except Exception as e:
    print("❌ Pandas ile okuma hatasi:", e)

print("\n📌 PySpark ile Parquet okuma ve görüntüleme:")
try:
    spark = SparkSession.builder \
        .appName("ParquetViewer") \
        .master("local[*]") \
        .getOrCreate()

    df_spark = spark.read.parquet(parquet_path)
    print("✅ Spark Parquet Çıktısı:")
    df_spark.show(50)
    print("\nℹ️ Şema bilgisi:")
    df_spark.printSchema()
    print("\nℹ️ Spark ile okunan ve görüntülenen toplam kayit sayisi:", df_spark.count())

    spark.stop()
except Exception as e:
    print("❌ PySpark ile okuma hatasi:", e)
