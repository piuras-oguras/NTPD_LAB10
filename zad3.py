from pyspark.sql import SparkSession
import os

spark = SparkSession.builder.appName("Lab10").getOrCreate()

data_dir = "/opt/spark/work-dir/data"
output_dir = "/opt/spark/work-dir/output"

os.makedirs(data_dir, exist_ok=True)
os.makedirs(output_dir, exist_ok=True)

transaction_path = f"{data_dir}/transactions.csv"
products_path = f"{data_dir}/products.csv"

transactions_csv = """transaction_id,product_id,region,price,quantity,customer_type
1,101,North,4500.00,2,Regular
2,102,South,80.00,10,Regular
3,103,East,150.00,5,Premium
4,104,West,900.00,1,Regular
5,105,North,650.00,4,Premium
6,106,South,1200.00,3,Premium
7,107,East,700.00,2,Regular
8,108,West,120.00,6,Regular
9,109,North,2300.00,2,Premium
10,110,South,3200.00,1,Premium
11,101,East,4500.00,1,Regular
12,102,North,80.00,15,Regular
13,103,South,150.00,8,Premium
14,104,East,900.00,2,Regular
15,105,West,650.00,3,Premium
16,106,North,1200.00,4,Premium
17,107,South,700.00,5,Regular
18,108,East,120.00,9,Regular
19,109,West,2300.00,1,Premium
20,110,North,3200.00,2,Premium
"""

products_csv = """product_id,product_name,category,supplier
101,Laptop,Electronics,TechMax
102,Mouse,Electronics,CompWorld
103,Keyboard,Electronics,CompWorld
104,Desk,Furniture,OfficePro
105,Chair,Furniture,OfficePro
106,Monitor,Electronics,TechMax
107,Printer,Electronics,PrintHouse
108,Lamp,Furniture,OfficePro
109,Tablet,Electronics,TechMax
110,Sofa,Furniture,HomeStyle
"""

with open(transaction_path, "w", encoding="utf-8") as file:
    file.write(transactions_csv)

with open(products_path, "w", encoding="utf-8") as file:
    file.write(products_csv)

transactions_df = spark.read.csv(transaction_path, header=True, inferSchema=True)
products_df = spark.read.csv(products_path, header=True, inferSchema=True)

transactions_df.createOrReplaceTempView("transactions_view")
products_df.createOrReplaceTempView("products_view")

print("Dane transakcyjne")
transactions_df.show()

print("Dane produktów")
products_df.show()

print("Schemat danych transakcyjnych")
transactions_df.printSchema()

print("Schemat danych produktów")
products_df.printSchema()

print("Agregacja suma sprzedaży, średnia cena i liczba transakcji dla każdego regionu")
aggregation_result = spark.sql("""
    SELECT 
        SUM(price * quantity) AS total_price,
        AVG(price) AS avg_price,
        COUNT(*) AS transaction_count
    FROM transactions_view
""")
aggregation_result.show()

print("Grupowanie po regionie")
group_by_region_result = spark.sql("""
    SELECT 
        region,
        SUM(price * quantity) AS total_sales,
        COUNT(*) AS transaction_count
    FROM transactions_view
    GROUP BY region
    ORDER BY total_sales DESC
""")
group_by_region_result.show()

print("Filtrowanie transakcji, gdzie wartość zamówienia przekracza 1000")
filtered_result = spark.sql("""
    SELECT 
        transaction_id,
        product_id,
        region,
        price,
        quantity,
        ROUND(price * quantity, 2) AS transaction_value
    FROM transactions_view
    WHERE price * quantity > 1000
    ORDER BY transaction_value DESC
""")
filtered_result.show()

print("JOIN dwóch widoków")
join_result = spark.sql("""
    SELECT 
        t.transaction_id,
        p.product_name,
        p.category,
        p.supplier,
        t.region,
        t.customer_type,
        t.price,
        t.quantity,
        ROUND(t.price * t.quantity, 2) AS transaction_value
    FROM transactions_view t
    JOIN products_view p ON t.product_id = p.product_id
    ORDER BY transaction_value DESC
""")
join_result.show()

print("Grupowanie po regionie i kategorii po wykonaniu JOIN")
region_category_result = spark.sql("""
    SELECT 
        t.region,
        p.category,
        SUM(t.price * t.quantity) AS total_sales,
        COUNT(*) AS transaction_count
    FROM transactions_view t
    JOIN products_view p ON t.product_id = p.product_id
    GROUP BY t.region, p.category
    ORDER BY total_sales DESC
""")
region_category_result.show()

result_path = f"{output_dir}/region_category_sales.csv"
region_category_result.coalesce(1).write.mode("overwrite").option("header", True).csv(result_path)

spark.stop()