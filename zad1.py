from pyspark.sql import SparkSession

spark = SparkSession.builder.appName("Lab10").getOrCreate()

sales_data = [
    (1, "Laptop", "Electronics", 4500.00, 2),
    (2, "Mouse", "Electronics", 80.00, 10),
    (3, "Keyboard", "Electronics", 150.00, 5),
    (4, "Desk", "Furniture", 900.00, 1),
    (5, "Chair", "Furniture", 650.00, 4),
    (6, "Monitor", "Electronics", 1200.00, 3)
]

columns = ["id", "product_name", "category", "price", "quantity"]
df = spark.createDataFrame(sales_data, columns)

parquet_path = "/opt/spark/work-dir/data/sales_parquet"
df.write.mode("overwrite").parquet(parquet_path)
df_parquet = spark.read.parquet(parquet_path)

print("Kilka pierwszych wierszy danych")
df_parquet.show()

print("Struktura danych")
df_parquet.printSchema()

spark.stop()

