from pyspark.sql import SparkSession
from pyspark.sql.functions import *
from pyspark.sql.types import *

def run_silver():
    spark = SparkSession.builder.appName("SilverLayer").getOrCreate()

    df_customers = spark.read.parquet('OList_Project/bronze/customers')
    df_location  = spark.read.parquet('OList_Project/bronze/location')
    df_items     = spark.read.parquet('OList_Project/bronze/items')
    df_payments  = spark.read.parquet('OList_Project/bronze/payments')
    df_reviews   = spark.read.parquet('OList_Project/bronze/reviews')
    df_orders    = spark.read.parquet('OList_Project/bronze/orders')
    df_products  = spark.read.parquet('OList_Project/bronze/products')
    df_sellers   = spark.read.parquet('OList_Project/bronze/sellers')
    df_category  = spark.read.parquet('OList_Project/bronze/category')

    # --------------------- Customers ---------------------
    df_customers = df_customers.dropDuplicates(["customer_unique_id"])
    df_customers = df_customers.withColumn("customer_city", initcap(trim(col("customer_city")))) \
                               .withColumn("customer_state", upper(trim(col("customer_state"))))

    # --------------------- Location ---------------------
    df_location = df_location.withColumn("geolocation_lat", col("geolocation_lat").cast(DoubleType())) \
                             .withColumn("geolocation_lng", col("geolocation_lng").cast(DoubleType()))
    df_location = df_location.dropDuplicates(["geolocation_zip_code_prefix", "geolocation_lat", "geolocation_lng"])
    df_location = df_location.withColumn("geolocation_city", initcap(trim(col("geolocation_city")))) \
                             .withColumn("geolocation_state", upper(trim(col("geolocation_state"))))
    df_location = df_location.filter((col("geolocation_lat").between(-90, 90)) & 
                                     (col("geolocation_lng").between(-180, 180)))

    # --------------------- Items ---------------------
    df_items = df_items.withColumn("order_item_id", col("order_item_id").cast(IntegerType())) \
                       .withColumn("shipping_limit_date", to_timestamp(col("shipping_limit_date"))) \
                       .withColumn("price", col("price").cast(DoubleType())) \
                       .withColumn("freight_value", col("freight_value").cast(DoubleType()))

    df_items = df_items.dropDuplicates(["order_id","order_item_id"])
    df_items = df_items.withColumn("Total_Value", col("price") + col("freight_value"))

    # --------------------- Payments ---------------------
    df_payments = df_payments.withColumn("payment_sequential", col("payment_sequential").cast(IntegerType())) \
                             .withColumn("payment_installments", col("payment_installments").cast(IntegerType())) \
                             .withColumn("payment_value", col("payment_value").cast(DoubleType()))
    df_payments = df_payments.dropDuplicates(["order_id", "payment_sequential"])

    # --------------------- Reviews ---------------------
    df_clean_reviews = df_reviews.filter(col("review_id").isNotNull()) \
                                 .filter(col("order_id").isNotNull()) \
                                 .filter(col("review_score").isNotNull()) \
                                 .filter(col("review_creation_date").isNotNull()) \
                                 .withColumn("review_comment_title", coalesce(col("review_comment_title"), lit(""))) \
                                 .withColumn("review_comment_message", coalesce(col("review_comment_message"), lit("No review message")))

    df_clean_reviews = df_clean_reviews.withColumn(
        "review_score",
        when(col("review_score").rlike("^[1-5]$"), col("review_score").cast("int"))
    )

    df_clean_reviews = df_clean_reviews.filter(col("review_score").isNotNull())

    df_clean_reviews = df_clean_reviews.withColumn(
        "review_creation_date",
        expr("try_to_timestamp(review_creation_date, 'yyyy-MM-dd HH:mm:ss')")
    )

    df_clean_reviews = df_clean_reviews.filter(col("review_creation_date").isNotNull())

    df_clean_reviews = df_clean_reviews.withColumn(
        "review_answer_timestamp",
        expr("try_to_timestamp(review_answer_timestamp, 'yyyy-MM-dd HH:mm:ss')")
    )

    df_clean_reviews = df_clean_reviews.withColumn(
        "review_comment_title",
        regexp_replace(col("review_comment_title"), r"[^\x00-\x7F]", "")
    ).withColumn(
        "review_comment_message",
        regexp_replace(col("review_comment_message"), r"[^\x00-\x7F]", "")
    )

    # --------------------- Orders ---------------------
    df_clean_orders = df_orders.select(
        "order_id",
        "customer_id",
        "order_status",
        "order_purchase_timestamp",
        "order_approved_at",
        "order_delivered_carrier_date",
        "order_delivered_customer_date",
        "order_estimated_delivery_date"
    ) \
    .withColumn("is_approved_missing", when(col("order_approved_at").isNull(),1 ).otherwise(0)) \
    .withColumn("is_carrier_date_missing", when(col("order_delivered_carrier_date").isNull(), 1).otherwise(0)) \
    .withColumn("is_delivery_missing", when(col("order_delivered_customer_date").isNull(), 1).otherwise(0))

    df_clean_orders = df_clean_orders.withColumn("order_purchase_timestamp", to_timestamp(col("order_purchase_timestamp"))) \
                                     .withColumn("order_approved_at", to_timestamp(col("order_approved_at"))) \
                                     .withColumn("order_delivered_carrier_date", to_timestamp(col("order_delivered_carrier_date"))) \
                                     .withColumn("order_delivered_customer_date", to_timestamp(col("order_delivered_customer_date"))) \
                                     .withColumn("order_estimated_delivery_date", to_timestamp(col("order_estimated_delivery_date")))

    # --------------------- Products ---------------------
    df_clean_products = df_products.withColumnRenamed("product_name_lenght", "product_name_length") \
                                   .withColumnRenamed("product_description_lenght", "product_description_length")

    df_clean_products = df_clean_products.withColumn("product_name_length", col("product_name_length").cast(IntegerType())) \
                                         .withColumn("product_description_length", col("product_description_length").cast(IntegerType())) \
                                         .withColumn("product_photos_qty", col("product_photos_qty").cast(IntegerType())) \
                                         .withColumn("product_weight_g", col("product_weight_g").cast(IntegerType())) \
                                         .withColumn("product_length_cm", col("product_length_cm").cast(IntegerType())) \
                                         .withColumn("product_height_cm", col("product_height_cm").cast(IntegerType())) \
                                         .withColumn("product_width_cm", col("product_width_cm").cast(IntegerType()))

    df_clean_products = df_clean_products.withColumn("product_category_name", coalesce(col("product_category_name"), lit("unknown"))) \
                                         .withColumn("product_name_length", coalesce(col("product_name_length"), lit(0))) \
                                         .withColumn("product_description_length", coalesce(col("product_description_length"), lit(0))) \
                                         .withColumn("product_photos_qty", coalesce(col("product_photos_qty"), lit(0))) \
                                         .withColumn("product_weight_g", coalesce(col("product_weight_g"), lit(1))) \
                                         .withColumn("product_length_cm", coalesce(col("product_length_cm"), lit(1))) \
                                         .withColumn("product_height_cm", coalesce(col("product_height_cm"), lit(1))) \
                                         .withColumn("product_width_cm", coalesce(col("product_width_cm"), lit(1)))

    # --------------------- Sellers ---------------------
    df_clean_sellers = df_sellers.withColumn("seller_city", initcap(trim(col("seller_city")))) \
                                 .withColumn("seller_state", upper(trim(col("seller_state"))))

    # --------------------- Write ---------------------
    df_customers.write.mode("overwrite").parquet("OList_Project/silver/customers")
    df_location.write.mode("overwrite").parquet("OList_Project/silver/location")
    df_items.write.mode("overwrite").parquet("OList_Project/silver/items")
    df_payments.write.mode("overwrite").parquet("OList_Project/silver/payments")
    df_clean_reviews.write.mode("overwrite").parquet("OList_Project/silver/reviews")
    df_clean_orders.write.mode("overwrite").parquet("OList_Project/silver/orders")
    df_clean_products.write.mode("overwrite").parquet("OList_Project/silver/products")
    df_clean_sellers.write.mode("overwrite").parquet("OList_Project/silver/sellers")
    df_category.write.mode("overwrite").parquet("OList_Project/silver/category_translation")

    print("Silver DONE")

    spark.stop()

if __name__ == "__main__":
    run_silver()
