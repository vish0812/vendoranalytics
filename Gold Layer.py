# Databricks notebook source
# NOTEBOOK: 04_gold_aggregates

from pyspark.sql.functions import col, sum as sum_, count, lag, round as round_, expr
from pyspark.sql.window import Window

print("🏗 Building Gold aggregates...")

silver = spark.table("silver_orders")

# DAILY
gold_daily = (
    silver
    .groupBy("vendor_id", "order_date")
    .agg(
        sum_("amount").alias("total_revenue"),
        sum_("net_amount").alias("net_revenue"),
        count("*").alias("orders"),
        count(when(col("status") == "RETURNED", True)).alias("returns")
    )
    .withColumn(
        "return_rate",
        expr("CASE WHEN orders > 0 THEN returns * 1.0 / orders ELSE 0 END")
    )
)


gold_daily.write.mode("overwrite").format("delta").saveAsTable("gold_vendor_daily")

# WEEKLY (with WoW growth)
weekly = (
    silver
    .groupBy("vendor_id", "order_week")
    .agg(
        sum_("net_amount").alias("weekly_revenue"),
        count("*").alias("weekly_orders")
    )
)

w = Window.partitionBy("vendor_id").orderBy("order_week")
gold_weekly = (
    weekly
    .withColumn("prev_week_revenue", lag("weekly_revenue", 1).over(w))
    .withColumn(
        "wow_growth_pct",
        expr(
            "CASE WHEN prev_week_revenue IS NULL OR prev_week_revenue = 0 "
            "THEN NULL ELSE (weekly_revenue - prev_week_revenue) * 100.0 / prev_week_revenue END"
        )
    )
)

gold_weekly.write.mode("overwrite").format("delta").saveAsTable("gold_vendor_weekly")

print("✅ Gold tables created: gold_vendor_daily, gold_vendor_weekly")

# quick sanity check
spark.sql("""
SELECT vendor_id,
       SUM(net_revenue) AS revenue_30d,
       SUM(orders) AS orders_30d
FROM gold_vendor_daily
WHERE order_date >= dateadd(day, -30, current_date())
GROUP BY vendor_id
ORDER BY revenue_30d DESC
LIMIT 10
""").show()
