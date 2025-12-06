from pyspark.sql import SparkSession
from pyspark.sql.functions import *
from pyspark.sql.types import *

def run_gold():
    spark = SparkSession.builder.appName("GoldLayer").getOrCreate()

    customers = spark.read.parquet("OList_Project/silver/customers")
    orders = spark.read.parquet("OList_Project/silver/orders")
    items = spark.read.parquet("OList_Project/silver/items")
    products = spark.read.parquet("OList_Project/silver/products")
    sellers = spark.read.parquet("OList_Project/silver/sellers")
    payments = spark.read.parquet("OList_Project/silver/payments")
    reviews = spark.read.parquet("OList_Project/silver/reviews")
    location = spark.read.parquet("OList_Project/silver/location")
    category_translation = spark.read.parquet("OList_Project/silver/category_translation")

    ## customer dimension
    dim_customer = customers.selectExpr(
    "crc32(customer_id) AS customer_sk",
    "customer_id",
    "customer_unique_id",
    "customer_zip_code_prefix",
    "customer_city",
    "customer_state"
    )

    dim_seller = sellers.selectExpr(
    "crc32(seller_id) AS seller_sk",
    "seller_id",
    "seller_zip_code_prefix",
    "seller_city",
    "seller_state"
    )

    dim_product = products \
    .withColumn("product_name_length", col("product_name_length").cast("int")) \
    .withColumn("product_description_length", col("product_description_length").cast("int")) \
    .withColumn("product_photos_qty", col("product_photos_qty").cast("int")) \
    .withColumn("product_weight_g", col("product_weight_g").cast("double")) \
    .withColumn("product_length_cm", col("product_length_cm").cast("double")) \
    .withColumn("product_height_cm", col("product_height_cm").cast("double")) \
    .withColumn("product_width_cm", col("product_width_cm").cast("double")) \
    .join(category_translation, "product_category_name", "left") \
    .selectExpr(
        "crc32(product_id) AS product_sk",
        "product_id",
        "product_category_name",
        "product_category_name_english",
        "product_name_length",
        "product_description_length",
        "product_photos_qty",
        "product_weight_g",
        "product_length_cm",
        "product_height_cm",
        "product_width_cm"
    )


    dim_geography = location.selectExpr(
    "crc32(geolocation_zip_code_prefix) AS geo_sk",
    "geolocation_zip_code_prefix AS zip_prefix",
    "CAST(geolocation_lat AS double) AS latitude",
    "CAST(geolocation_lng AS double) AS longitude",
    "geolocation_city",
    "geolocation_state"
    )
    
    all_dates = orders.select("order_purchase_timestamp") \
    .union(orders.select("order_approved_at")) \
    .union(orders.select("order_delivered_carrier_date")) \
    .union(orders.select("order_delivered_customer_date")) \
    .union(orders.select("order_estimated_delivery_date")) \
    .union(items.select("shipping_limit_date")) \
    .union(reviews.select("review_creation_date")) \
    .union(reviews.select("review_answer_timestamp"))

    dim_date = all_dates \
    .withColumn("date_day", date_trunc("day", col("order_purchase_timestamp"))) \
    .select("date_day").distinct() \
    .withColumn("date_sk", crc32(col("date_day").cast("string"))) \
    .withColumn("year", year("date_day")) \
    .withColumn("month", month("date_day")) \
    .withColumn("day", dayofmonth("date_day")) \
    .withColumn("weekday", date_format("date_day", "E")) \
    .withColumn("year_month", date_format("date_day", "yyyy-MM"))

    dim_review = reviews.selectExpr(
    "crc32(review_id) AS review_sk",
    "review_id",
    "review_score",
    "review_comment_title",
    "review_comment_message"
    )

    fact_order_items = items.join(orders, "order_id") \
    .withColumn("customer_sk", crc32(col("customer_id"))) \
    .withColumn("product_sk", crc32(col("product_id"))) \
    .withColumn("seller_sk", crc32(col("seller_id"))) \
    .withColumn("purchase_date_sk", crc32(to_date("order_purchase_timestamp").cast("string"))) \
    .withColumn("approved_date_sk", crc32(to_date("order_approved_at").cast("string"))) \
    .withColumn("carrier_date_sk", crc32(to_date("order_delivered_carrier_date").cast("string"))) \
    .withColumn("delivered_date_sk", crc32(to_date("order_delivered_customer_date").cast("string"))) \
    .withColumn("estimated_date_sk", crc32(to_date("order_estimated_delivery_date").cast("string"))) \
    .withColumn("shipping_limit_date_sk", crc32(to_date("shipping_limit_date").cast("string"))) \
    .withColumn("price", col("price").cast("double")) \
    .withColumn("freight_value", col("freight_value").cast("double")) \
    .withColumn("gross_revenue", expr("price + freight_value"))

    fact_payments = payments.join(orders, "order_id") \
    .withColumn("customer_sk", crc32(col("customer_id"))) \
    .withColumn("purchase_date_sk", crc32(to_date("order_purchase_timestamp").cast("string"))) \
    .withColumn("payment_installments", col("payment_installments").cast("int")) \
    .withColumn("payment_value", col("payment_value").cast("double"))

    fact_order_reviews = reviews.select(
    col("order_id"),
    crc32(col("review_id")).alias("review_sk"),
    crc32(to_date("review_creation_date").cast("string")).alias("review_creation_date_sk"),
    crc32(to_date("review_answer_timestamp").cast("string")).alias("review_answer_date_sk"),
    col("review_score")
    )


    dim_customer.write.mode("overwrite").parquet("OList_Project/gold/dim_customer")
    dim_seller.write.mode("overwrite").parquet("OList_Project/gold/dim_seller")
    dim_product.write.mode("overwrite").parquet("OList_Project/gold/dim_product")
    dim_geography.write.mode("overwrite").parquet("OList_Project/gold/dim_geography")
    dim_date.write.mode("overwrite").parquet("OList_Project/gold/dim_date")
    dim_review.write.mode("overwrite").parquet("OList_Project/gold/dim_review")

    fact_order_items.write.mode("overwrite").parquet("OList_Project/gold/fact_order_items")
    fact_payments.write.mode("overwrite").parquet("OList_Project/gold/fact_payments")
    fact_order_reviews.write.mode("overwrite").parquet("OList_Project/gold/fact_order_reviews")



    print("Gold DONE")

    spark.stop()

if __name__ == "__main__":
    run_gold()
