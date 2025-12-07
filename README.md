# E-Commerce Olist Data Engineering Project  
End-to-End PySpark • Medallion Architecture • Airflow Orchestration

This project is a complete Data Engineering pipeline built using **PySpark**, following the **Medallion Architecture (Bronze → Silver → Gold)**, and orchestrated with **Apache Airflow**.  
The goal is to process and prepare E-Commerce data from Olist for analytics and reporting.

---

## Project Architecture

### **Bronze Layer**
- Ingest raw CSV files (Products, Orders, Customers, Payments, .... ).
- Store as Parquet.
- No transformations applied (raw but structured).

### **Silver Layer**
- Cleaning & standardization:
  - Handle null values  
  - Fix incorrect data types  
  - Remove duplicates  
  - Normalize column names  
- Joins between orders, customers, products, payments, ... .
- Output is clean, analytics-ready data.

### **Gold Layer**
- Business-level curated tables:
    -- dim_customer
    -- dim_seller
    -- dim_product
    -- dim_geography
    -- dim_date
    -- dim_review
    -- fact_order_items
    -- fact_payments
    -- fact_order_reviews
- Metrics added:
  - gross revenue  (calculated)
  - Price
  - freight_value
- Ready for BI dashboards & analytics.

---

## Technologies Used

| Technology       | Purpose |
|------------------|---------|
| **PySpark**       | Distributed ETL/ELT processing |
| **Apache Airflow** | Pipeline orchestration & scheduling |
| **Parquet**       | Efficient columnar storage |
| **Medallion Architecture** | Bronze → Silver → Gold |
| **Spark SQL**     | Analytical queries |

---

### Additional Analysis (Spark SQL)
Performed simple analytical queries using Spark SQL such as:
- Top-selling categories
- Monthly revenue trends
- average score of reviews by product category
- Payment behavior analysis


## Project Structure

```plaintext
OList_Project/
│
├── dags/
│   └── olist_etl.py        # Airflow DAG (bronze → silver → gold)
│
├── scripts/
│   ├── bronze_layer.py     # Raw to Bronze
│   ├── silver_layer.py     # Bronze to Silver
│   └── gold_layer.py       # Silver to Gold
│
├── data/                   # Raw files (ignored in repo)
│
└── README.md

