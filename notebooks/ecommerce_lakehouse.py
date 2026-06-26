# Databricks notebook source
# Connect Databricks to Azure Data Lake Storage Gen2
storage_account_name = "disneydatalake"
storage_account_key = "YOUR_STORAGE_ACCOUNT_KEY"
spark.conf.set(
    f"fs.azure.account.key.{storage_account_name}.dfs.core.windows.net",
    storage_account_key
)

print("Storage account connected.")

# COMMAND ----------

# MAGIC %pip install faker pandas

# COMMAND ----------

from pyspark.sql import SparkSession
from faker import Faker
import random
from datetime import datetime, timedelta
import pandas as pd

# --- Config ---
storage_account = "disneydatalake"
bronze_path = f"abfss://bronze@{storage_account}.dfs.core.windows.net"

fake = Faker("en_GB")
Faker.seed(42)
random.seed(42)

# --- Generate raw customers ---
customers = []
for i in range(1, 201):
    customers.append({
        "customer_id": i,
        "first_name": fake.first_name(),
        "last_name": fake.last_name(),
        "email": fake.email(),
        "city": fake.city(),
        "country": "United Kingdom",
        "tier": random.choice(["Bronze", "Silver", "Gold"]),
        "signup_date": str(fake.date_between(start_date="-3y", end_date="-1m")),
        "is_active": random.choice([1, 1, 1, 0])
    })

# --- Generate raw products ---
products = [
    {"product_id": 1, "product_name": "Wireless Headphones", "category": "Electronics", "unit_price": 79.99},
    {"product_id": 2, "product_name": "Running Shoes", "category": "Sports", "unit_price": 54.99},
    {"product_id": 3, "product_name": "Coffee Table", "category": "Home & Garden", "unit_price": 129.99},
    {"product_id": 4, "product_name": "Python Programming Book", "category": "Books", "unit_price": 29.99},
    {"product_id": 5, "product_name": "Yoga Mat", "category": "Sports", "unit_price": 24.99},
    {"product_id": 6, "product_name": "Smart Watch", "category": "Electronics", "unit_price": 199.99},
    {"product_id": 7, "product_name": "Winter Jacket", "category": "Clothing", "unit_price": 89.99},
    {"product_id": 8, "product_name": "Board Game", "category": "Toys", "unit_price": 34.99},
    {"product_id": 9, "product_name": "Desk Lamp", "category": "Home & Garden", "unit_price": 44.99},
    {"product_id": 10, "product_name": "Bluetooth Speaker", "category": "Electronics", "unit_price": 59.99},
]

# --- Generate raw orders ---
orders = []
statuses = ["completed", "completed", "completed", "returned", "cancelled"]
for i in range(1, 1001):
    product = random.choice(products)
    quantity = random.randint(1, 5)
    discount_pct = random.choice([0, 0, 0, 5, 10, 15])
    total = round(product["unit_price"] * quantity * (1 - discount_pct/100), 2)
    orders.append({
        "order_id": i,
        "customer_id": random.randint(1, 200),
        "product_id": product["product_id"],
        "order_date": str(fake.date_between(start_date="-1y", end_date="today")),
        "quantity": quantity,
        "unit_price": product["unit_price"],
        "discount_pct": discount_pct,
        "total_amount": total,
        "status": random.choice(statuses)
    })

# --- Write to Bronze layer as JSON (raw format) ---
customers_df = spark.createDataFrame(pd.DataFrame(customers))
products_df = spark.createDataFrame(pd.DataFrame(products))
orders_df = spark.createDataFrame(pd.DataFrame(orders))

customers_df.write.mode("overwrite").json(f"{bronze_path}/customers")
products_df.write.mode("overwrite").json(f"{bronze_path}/products")
orders_df.write.mode("overwrite").json(f"{bronze_path}/orders")

print(f"Bronze layer loaded:")
print(f"  Customers: {customers_df.count()} rows")
print(f"  Products: {products_df.count()} rows")
print(f"  Orders: {orders_df.count()} rows")

# COMMAND ----------

from pyspark.sql.functions import col, lower, upper, trim, to_date, concat, lit

# --- Paths ---
silver_path = f"abfss://silver@{storage_account}.dfs.core.windows.net"

# --- Read from Bronze ---
customers_raw = spark.read.json(f"{bronze_path}/customers")
products_raw = spark.read.json(f"{bronze_path}/products")
orders_raw = spark.read.json(f"{bronze_path}/orders")

# --- Clean customers ---
customers_silver = customers_raw \
    .withColumn("email", lower(trim(col("email")))) \
    .withColumn("tier", upper(trim(col("tier")))) \
    .withColumn("signup_date", to_date(col("signup_date"))) \
    .withColumn("full_name", concat(col("first_name"), lit(" "), col("last_name"))) \
    .filter(col("customer_id").isNotNull()) \
    .filter(col("email").isNotNull()) \
    .dropDuplicates(["customer_id"])

# --- Clean products ---
products_silver = products_raw \
    .withColumn("category", upper(trim(col("category")))) \
    .withColumn("unit_price", col("unit_price").cast("decimal(10,2)")) \
    .filter(col("product_id").isNotNull()) \
    .dropDuplicates(["product_id"])

# --- Clean orders ---
orders_silver = orders_raw \
    .withColumn("order_date", to_date(col("order_date"))) \
    .withColumn("status", lower(trim(col("status")))) \
    .withColumn("total_amount", col("total_amount").cast("decimal(10,2)")) \
    .filter(col("order_id").isNotNull()) \
    .filter(col("customer_id").isNotNull()) \
    .filter(col("product_id").isNotNull()) \
    .dropDuplicates(["order_id"])

# --- Write to Silver as Delta ---
customers_silver.write.mode("overwrite").format("delta").save(f"{silver_path}/customers")
products_silver.write.mode("overwrite").format("delta").save(f"{silver_path}/products")
orders_silver.write.mode("overwrite").format("delta").save(f"{silver_path}/orders")

print("Silver layer loaded:")
print(f"  Customers: {customers_silver.count()} rows")
print(f"  Products: {products_silver.count()} rows")
print(f"  Orders: {orders_silver.count()} rows")

# COMMAND ----------

from pyspark.sql.functions import sum, count, avg, round, month, year

# --- Paths ---
gold_path = f"abfss://gold@{storage_account}.dfs.core.windows.net"

# --- Read from Silver ---
customers = spark.read.format("delta").load(f"{silver_path}/customers")
products = spark.read.format("delta").load(f"{silver_path}/products")
orders = spark.read.format("delta").load(f"{silver_path}/orders")

# --- Gold 1: Revenue by product category ---
revenue_by_category = orders \
    .join(products, "product_id") \
    .groupBy("category") \
    .agg(
        sum("total_amount").alias("total_revenue"),
        count("order_id").alias("total_orders"),
        round(avg("total_amount"), 2).alias("avg_order_value")
    ) \
    .orderBy("total_revenue", ascending=False)

# --- Gold 2: Revenue by customer tier ---
revenue_by_tier = orders \
    .join(customers, "customer_id") \
    .groupBy("tier") \
    .agg(
        sum("total_amount").alias("total_revenue"),
        count("order_id").alias("total_orders"),
        round(avg("total_amount"), 2).alias("avg_order_value")
    ) \
    .orderBy("total_revenue", ascending=False)

# --- Gold 3: Monthly revenue trend ---
monthly_revenue = orders \
    .withColumn("month", month("order_date")) \
    .withColumn("year", year("order_date")) \
    .groupBy("year", "month") \
    .agg(
        sum("total_amount").alias("total_revenue"),
        count("order_id").alias("total_orders")
    ) \
    .orderBy("year", "month")

# --- Write to Gold as Delta ---
revenue_by_category.write.mode("overwrite").format("delta").save(f"{gold_path}/revenue_by_category")
revenue_by_tier.write.mode("overwrite").format("delta").save(f"{gold_path}/revenue_by_tier")
monthly_revenue.write.mode("overwrite").format("delta").save(f"{gold_path}/monthly_revenue")

print("Gold layer loaded:")
revenue_by_category.show()
revenue_by_tier.show()
monthly_revenue.show()