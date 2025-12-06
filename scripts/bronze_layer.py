from pyspark.sql import SparkSession
from pyspark.sql.functions import *
from pyspark.sql.types import *

def run_bronze():
    spark = SparkSession.builder.appName("BronzeLayer").getOrCreate()

    df_customers = spark.read.option('header', True).csv('OList_Project/Raw/olist_customers_dataset.csv')
    df_location  = spark.read.option('header', True).csv('OList_Project/Raw/olist_geolocation_dataset.csv')
    df_items     = spark.read.option('header', True).csv('OList_Project/Raw/olist_order_items_dataset.csv')
    df_payments  = spark.read.option('header', True).csv('OList_Project/Raw/olist_order_payments_dataset.csv')
    df_reviews   = spark.read.option('header', True).csv('OList_Project/Raw/olist_order_reviews_dataset.csv')
    df_orders    = spark.read.option('header', True).csv('OList_Project/Raw/olist_orders_dataset.csv')
    df_products  = spark.read.option('header', True).csv('OList_Project/Raw/olist_products_dataset.csv')
    df_sellers   = spark.read.option('header', True).csv('OList_Project/Raw/olist_sellers_dataset.csv')
    df_category  = spark.read.option('header', True).csv('OList_Project/Raw/product_category_name_translation.csv')

    df_customers.write.mode("overwrite").parquet("OList_Project/bronze/customers")
    df_location.write.mode("overwrite").parquet("OList_Project/bronze/location")
    df_items.write.mode("overwrite").parquet("OList_Project/bronze/items")     
    df_payments.write.mode("overwrite").parquet("OList_Project/bronze/payments")  
    df_reviews.write.mode("overwrite").parquet("OList_Project/bronze/reviews")   
    df_orders.write.mode("overwrite").parquet("OList_Project/bronze/orders")    
    df_products.write.mode("overwrite").parquet("OList_Project/bronze/products")  
    df_sellers.write.mode("overwrite").parquet("OList_Project/bronze/sellers")  
    df_category.write.mode("overwrite").parquet("OList_Project/bronze/category")  

    print("Bronze layer running... (temporary)")

    spark.stop()

if __name__ == "__main__":
    run_bronze()
