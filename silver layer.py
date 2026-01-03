# Databricks notebook source
# NOTEBOOK: 03_silver_orders

from pyspark.sql.functions import col, when, date_trunc

print("🏗 Transforming Bronze → Silver...")

bronze = spark.table("bronze_orders")



silver = (
    bronze
    # basic data quality filters
    .filter(col("order_id").isNotNull())
    .filter(col("vendor_id").isNotNull())
    .filter(col("customer_id").isNotNull())
    .filter(col("amount") > 0)
    .filter(col("order_date").isNotNull())
    # derived fields
    .withColumn(
        "net_amount",
        when(col("status") == "RETURNED", -col("amount")).otherwise(col("amount"))
    )
    .withColumn("order_week", date_trunc("week", col("order_date")))
    .withColumn("order_month", date_trunc("month", col("order_date")))
)

silver.write.mode("overwrite").format("delta").saveAsTable("silver_orders")

print("✅ Silver table created: silver_orders")
print(f"📊 Row count: {spark.table('silver_orders').count()}")

# quick sanity checks
spark.sql("""
SELECT status,
       COUNT(*) AS cnt,
       ROUND(AVG(amount), 2) AS avg_amount,
       ROUND(AVG(CASE WHEN status = 'RETURNED' THEN 1 ELSE 0 END) * 100, 2) AS return_rate_pct
FROM silver_orders
GROUP BY status
ORDER BY cnt DESC
""").show()
