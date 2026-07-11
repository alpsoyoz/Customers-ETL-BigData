import os
import shutil
import pandas as pd
from pyspark.sql import SparkSession
from src.transformations import normalize_data, dedup_data
# Dosya yolları

input_path = r"C:/Users/DTASOYOZ/Desktop/customers/data/customers.csv"
pandas_output_path = r"C:/Users/DTASOYOZ/Desktop/customers/output/customers_pandas.csv"
pandas_parquet_output = r"C:/Users/DTASOYOZ/Desktop/customers/output/customers_parquet"

# Output klasörü oluştur / temizle
output_folder = os.path.dirname(pandas_output_path)
os.makedirs(output_folder, exist_ok=True)
if os.path.exists(pandas_parquet_output):
    shutil.rmtree(pandas_parquet_output)

# Spark session oluştur
spark = SparkSession.builder \
    .appName("Customers CSV to Parquet") \
    .getOrCreate()

# CSV okuma
try:
    df = spark.read.option("header", True).option("inferSchema", True).csv(input_path)
    print("✅ CSV başarıyla okundu")
except Exception as e:
    print("❌ CSV okunamadı:", e)
    spark.stop()
    exit()

# Spark DataFrame normalize et ve duplicate temizle
try:
    df = normalize_data(df)
    df = dedup_data(df)
    print("✅ Spark veri temizleme ve normalize işlemleri tamamlandı")
except Exception as e:
    print("❌ Spark veri temizleme sırasında hata:", e)
    spark.stop()
    exit()

# Spark -> Pandas
try:
    df_pd = df.toPandas()
    df_pd.to_csv(pandas_output_path, index=False)
    print(f"✅ Pandas CSV olarak kaydedildi: {pandas_output_path}")
except Exception as e:
    print("❌ Pandas CSV kaydedilemedi:", e)
    spark.stop()
    exit()

# Pandas -> Parquet
try:
    df_pd.to_parquet(pandas_parquet_output, index=False)
    print(f"✅ Parquet kaydedildi: {pandas_parquet_output}")
except Exception as e:
    print("❌ Parquet kaydedilemedi:", e)
    
# Spark session kapat
spark.stop()
