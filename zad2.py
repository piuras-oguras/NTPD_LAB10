from pyspark.sql import SparkSession
import os

spark = SparkSession.builder.appName("Lab10").getOrCreate()

csv_path = "/opt/spark/work-dir/data/sales.csv"

os.makedirs("/opt/spark/work-dir/data", exist_ok=True)

csv_content = """id,product_name,category,region,price,quantity
1,Laptop,Electronics,North,4500.00,2
2,Mouse,Electronics,South,80.00,10
3,Keyboard,Electronics,East,150.00,5
4,Desk,Furniture,West,900.00,1
5,Chair,Furniture,North,650.00,4
6,Monitor,Electronics,South,1200.00,3
7,Printer,Electronics,East,700.00,2
8,Lamp,Furniture,West,120.00,6
9,Tablet,Electronics,North,2300.00,2
10,Sofa,Furniture,South,3200.00,1
"""

with open(csv_path, "w", encoding="utf-8") as file:
    file.write(csv_content)

df_csv = spark.read.csv(csv_path, header=True, inferSchema=True)

df_csv.createOrReplaceTempView("sales_view")

print("Dane wczytane z pliku CSV:")
df_csv.show()

print("Struktura danych:")
df_csv.printSchema()

print("Wynik zapytania SQL: ")
result = spark.sql("""
    SELECT *
    FROM sales_view
    LIMIT 10
""")

result.show()
spark.stop()