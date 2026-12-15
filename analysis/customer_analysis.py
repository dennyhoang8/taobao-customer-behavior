import sys
from pyspark.sql import SparkSession
from pyspark import StorageLevel

bucket = sys.argv[1]
base = f"s3://{bucket}"

spark = SparkSession.builder \
    .appName("TaobaoCustomerAnalysis") \
    .getOrCreate()

spark.conf.set("spark.sql.session.timeZone", "Asia/Shanghai")
spark.conf.set("spark.sql.shuffle.partitions", "128")

events = spark.read.parquet(f"{base}/curated/events/")
events.createOrReplaceTempView("events")

def save_result(name, df):
    print(f"=== {name.upper()} ===")
    df.show(20, truncate=False)

    df.coalesce(1).write.mode("overwrite") \
        .option("header", "true") \
        .csv(f"{base}/analytics/results/{name}/")

# 1. Match customer interest to subsequent purchases

matched = spark.sql("""
    SELECT *,
        MIN(
            CASE WHEN behavior = 'buy'
            THEN event_epoch END
        ) OVER (
            PARTITION BY user_id, product_id
            ORDER BY event_epoch
            RANGE BETWEEN 1 FOLLOWING AND 172800 FOLLOWING
        ) AS next_purchase
    FROM events
    WHERE behavior IN ('pv', 'cart', 'buy')
""")

matched.createOrReplaceTempView("matched_events")

# 2. Retain eligible starting events with 48 hours
# of observation time and select one per customer,
# product and behavior.

conversion = spark.sql("""
    WITH ranked AS (
        SELECT *,
            ROW_NUMBER() OVER (
                PARTITION BY user_id, product_id, behavior
                ORDER BY event_epoch, category_id
            ) AS rn
        FROM matched_events
        WHERE behavior IN ('pv', 'cart')
        AND event_epoch <
            UNIX_TIMESTAMP('2017-12-04 00:00:00') - 172800
    )
    SELECT *,
        CASE
            WHEN next_purchase - event_epoch <= 86400
            THEN 1 ELSE 0
        END AS converted_24h,
        CASE
            WHEN next_purchase - event_epoch <= 172800
            THEN 1 ELSE 0
        END AS converted_48h
    FROM ranked
    WHERE rn = 1
""")

conversion.persist(StorageLevel.MEMORY_AND_DISK)
conversion.createOrReplaceTempView("conversion")

print(f"Eligible customer-product actions: {conversion.count()}")

# Analysis 1: View-to-purchase conversion

save_result("view_conversion", spark.sql("""
    SELECT
        COUNT(*) AS eligible_views,
        SUM(converted_24h) AS purchases_24h,
        SUM(converted_48h) AS purchases_48h,
        ROUND(100.0 * AVG(converted_24h), 4)
            AS conversion_24h_pct,
        ROUND(100.0 * AVG(converted_48h), 4)
            AS conversion_48h_pct
    FROM conversion
    WHERE behavior = 'pv'
"""))

# Analysis 2: Cart abandonment by category

save_result("cart_abandonment", spark.sql("""
    SELECT
        category_id,
        COUNT(*) AS eligible_carts,
        SUM(converted_48h) AS converted_carts,
        COUNT(*) - SUM(converted_48h)
            AS unconverted_carts,
        ROUND(100.0 * (1 - AVG(converted_48h)), 4)
            AS abandonment_pct
    FROM conversion
    WHERE behavior = 'cart'
    GROUP BY category_id
    HAVING COUNT(*) >= 1000
    ORDER BY abandonment_pct DESC
"""))

# Analysis 3: Hourly shopping activity

save_result("hourly_activity", spark.sql("""
    SELECT
        event_hour,
        COUNT(*) AS total_events,
        SUM(CASE WHEN behavior = 'pv'
            THEN 1 ELSE 0 END) AS views,
        SUM(CASE WHEN behavior = 'cart'
            THEN 1 ELSE 0 END) AS carts,
        SUM(CASE WHEN behavior = 'fav'
            THEN 1 ELSE 0 END) AS favorites,
        SUM(CASE WHEN behavior = 'buy'
            THEN 1 ELSE 0 END) AS purchases
    FROM events
    GROUP BY event_hour
    ORDER BY event_hour
"""))

# Analysis 4: Hourly purchase conversion

save_result("hourly_conversion", spark.sql("""
    SELECT
        event_hour,
        COUNT(*) AS eligible_views,
        SUM(converted_48h) AS converted_views,
        ROUND(100.0 * AVG(converted_48h), 4)
            AS conversion_pct
    FROM conversion
    WHERE behavior = 'pv'
    GROUP BY event_hour
    ORDER BY event_hour
"""))

# Analysis 5: Daily shopping trends

save_result("daily_trends", spark.sql("""
    SELECT
        event_date,
        COUNT(*) AS total_events,
        COUNT(DISTINCT user_id) AS active_users,
        SUM(CASE WHEN behavior = 'pv'
            THEN 1 ELSE 0 END) AS views,
        SUM(CASE WHEN behavior = 'cart'
            THEN 1 ELSE 0 END) AS carts,
        SUM(CASE WHEN behavior = 'fav'
            THEN 1 ELSE 0 END) AS favorites,
        SUM(CASE WHEN behavior = 'buy'
            THEN 1 ELSE 0 END) AS purchases
    FROM events
    GROUP BY event_date
    ORDER BY event_date
"""))

# Analysis 6: High-interest, low-conversion categories

save_result("category_opportunities", spark.sql("""
    SELECT
        category_id,
        COUNT(*) AS eligible_views,
        SUM(converted_48h) AS converted_views,
        ROUND(100.0 * AVG(converted_48h), 4)
            AS conversion_pct
    FROM conversion
    WHERE behavior = 'pv'
    GROUP BY category_id
    HAVING COUNT(*) >= 1000
    ORDER BY eligible_views DESC
"""))

# Analysis 7: Compare 24-hour and 48-hour cart abandonment

save_result("cart_abandonment_comparison", spark.sql("""
    SELECT
        category_id,
        COUNT(*) AS eligible_carts,
        SUM(converted_24h) AS converted_24h,
        SUM(converted_48h) AS converted_48h,
        COUNT(*) - SUM(converted_24h) AS unconverted_24h,
        COUNT(*) - SUM(converted_48h) AS unconverted_48h,
        ROUND(100.0 * (1 - AVG(converted_24h)), 4)
            AS abandonment_24h_pct,
        ROUND(100.0 * (1 - AVG(converted_48h)), 4)
            AS abandonment_48h_pct,
        SUM(converted_48h) - SUM(converted_24h)
            AS additional_conversions
    FROM conversion
    WHERE behavior = 'cart'
    GROUP BY category_id
    HAVING COUNT(*) >= 1000
    ORDER BY eligible_carts DESC
"""))

conversion.unpersist()

print("ALL SEVEN ANALYSES COMPLETED")

spark.stop()

