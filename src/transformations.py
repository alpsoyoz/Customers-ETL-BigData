from pyspark.sql.functions import col, lower, trim, udf
from pyspark.sql.types import StringType
import re
from src.deduplication import deduplicate_customers
from src.utils import iso_udf
# Telefon numarası temizleme fonksiyonu
# ---------------------------------------
def clean_phone_number(phone):
    if phone is None:
        return None

    phone = phone.strip()
    if phone.startswith("+"):
        phone = "+" + phone[1:].replace("+", "")
    else:
        phone = phone.replace("+", "")

    phone = re.sub(r"[^0-9\-\(\)\+]", "", phone)

    digits_only = re.sub(r"\D", "", phone)
    if len(digits_only) > 12:
        digits_only = digits_only[:12]

    result = ""
    digit_count = 0
    for ch in phone:
        if ch.isdigit():
            if digit_count < 12:
                result += ch
                digit_count += 1
        elif ch in ["-", "(", ")"] or (ch == "+" and result == ""):
            result += ch

    return result

clean_phone_number_udf = udf(clean_phone_number, StringType())
# Normalizasyon fonksiyonu
# ---------------------------------------
def normalize_data(df):
    df = df.withColumn("Email", lower(trim(col("Email")))) \
           .withColumn("Phone 1", clean_phone_number_udf(col("Phone 1"))) \
           .withColumn("Phone 2", clean_phone_number_udf(col("Phone 2"))) \
           .withColumn("country_iso3", iso_udf(col("Country")))
    return df
# Duplicate kayıtları temizle
# ---------------------------------------
def dedup_data(df):
    return deduplicate_customers(df)
