# Sprawozdanie nr 10
![PBS WTIiE logo CMYK poziom PL-01.png](https://pbs.edu.pl/upload/media/default/0001/01/b6cecfbda538ed95961609f41725eeecb1c0aaff.svg) <br>
**Nazwa ćwiczenia:** Analiza danych w Spark SQL <br>
**Przedmiot:** Nowoczesne techniki przetwarzania danych [LAB]<br>
**Student grupa:** Szymon Piórkowski, gr I <br>
**Data ćwiczeń:** 6.05.2026 r. <br>
**Data oddania sprawozdania:** 27.06.2026 r. <br>

## 1. Cel ćwiczenia

Celem ćwiczenia jest zapoznanie się z Spark SQL; wykonywanie zapytań SQL bezpośrednio na DataFrame lub na plikach zapisanych w formacie Parquet, CSV itd. obsługiwanych przez Spark.

## 2. Przebieg ćwiczenia

### **Część właściwa zadania**

### Zadanie 1: 
1. Upewnij się, że masz zainstalowane i skonfigurowane Apache Spark

Do przygotowania środowiska wykorzystano Docker Compose, który uruchamia lokalny klaster Apache Spark w kontenerach Dockera. Konfiguracja tworzy usługę spark-master odpowiedzialną za zarządzanie klastrem oraz usługę spark-worker, która wykonuje zadania obliczeniowe. 

```yaml
services:
  spark-master:
    image: apache/spark:3.5.1
    container_name: spark-master
    hostname: spark-master
    environment:
      - SPARK_LOCAL_HOSTNAME=spark-master
      - SPARK_MASTER_HOST=spark-master
      - SPARK_MASTER_PORT=7077
    command: >
      /opt/spark/bin/spark-class
      org.apache.spark.deploy.master.Master
      --host spark-master
      --port 7077
      --webui-port 8080
    ports:
      - "8080:8080"
      - "7077:7077"
    volumes:
      - ./:/opt/spark/work-dir
    networks:
      - spark-net

  spark-worker:
    image: apache/spark:3.5.1
    container_name: spark-worker
    hostname: spark-worker
    environment:
      - SPARK_LOCAL_HOSTNAME=spark-worker
      - SPARK_WORKER_WEBUI_PORT=8081
    command: >
      /opt/spark/bin/spark-class
      org.apache.spark.deploy.worker.Worker
      spark://spark-master:7077
      --webui-port 8081
    depends_on:
      - spark-master
    ports:
      - "8081:8081"
    volumes:
      - ./:/opt/spark/work-dir
    networks:
      - spark-net

networks:
  spark-net:
    driver: bridge
```



2. Przygotuj (lub pobierz z gotowych źródeł) plik Parquet z danymi (np. przykładowe dataset)

Przygotowano przykładowy zbiór danych sprzedażowych. Dane zawierają identyfikator produktu, nazwę produktu, kategorię, cenę oraz liczbę sztuk. Na podstawie listy rekordów utworzono DataFrame w PySpark, który następnie został wykorzystany do utworzenia pliku w formacie Parquet. 

```python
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
```

3. Wczytaj plik Parquet do obiektu DataFrame w PySpark

Utworzony DataFrame został zapisany do formatu Parquet. Następnie ten sam plik został ponownie wczytany. 

```python
parquet_path = "/opt/spark/work-dir/data/sales_parquet"
df.write.mode("overwrite").parquet(parquet_path)
df_parquet = spark.read.parquet(parquet_path)
```


4. Wyświetl kilka wierszy (metoda show()) i strukturę danych (metoda printSchema())

Po wczytaniu danych wyświetlono kilka pierwszych rekordów. Natępnie sprawdzono strukturę DataFrame, czyli nazwy kolumn oraz typy danych rozpoznane przez Spark.

```python
print("Kilka pierwszych wierszy danych")
df_parquet.show()

print("Struktura danych")
df_parquet.printSchema()
```

Skrypt został uruchomiony w kontenerze Dockera.

```
docker exec -it spark-master /opt/spark/bin/spark-submit --master spark://spark-master:7077 /opt/spark/work-dir/zad1.py
```

![Zrzut ekranu 2026-06-27 163106.png](Zrzuty%20ekranu/Zad%201/Zrzut%20ekranu%202026-06-27%20163106.png)

![Zrzut ekranu 2026-06-27 163109.png](Zrzuty%20ekranu/Zad%201/Zrzut%20ekranu%202026-06-27%20163109.png)


### Zadanie 2: 

1. Przygotuj (lub pobierz) plik CSV z danymi, np. z danymi demograficznymi, sprzedażą, logami systemowymi itp.

Przygotowano przykładowy plik CSV zawierający dane sprzedażowe. Dane obejmują identyfikator produktu, nazwę produktu, kategorię, region sprzedaży, cenę oraz ilość sprzedanych sztuk. Plik CSV został zapisany w katalogu roboczym kontenera Dockera.

```python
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


```


2. Wczytaj dane do DataFrame, pamiętając o nagłówku (header=True) i ewentualnie o wymuszeniu typów (inferSchema=True)

Przygotowany plik CSV został wczytany do DataFrame.

```python
df_csv = spark.read.csv(csv_path, header=True, inferSchema=True)
```


3. Zarejestruj wczytany DataFrame jako widok tymczasowy (Temporary View) za pomocą metody createOrReplaceTempView("nazwa_widoku");

Po wczytaniu danych plik został zarejestrowany jako tymczasowy widok SQL.

```python
df_csv.createOrReplaceTempView("sales_view")
```


4. Wykonaj proste zapytanie SQL (np. SELECT * FROM nazwa_widoku LIMIT 10) i wyświetl wynik

Wykonano zapytanie SQL, które pobiera pierwsze 10 rekordów z widoku tymczasowego.

```python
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
```
![Zrzut ekranu 2026-06-27 163840.png](Zrzuty%20ekranu/Zad%202/Zrzut%20ekranu%202026-06-27%20163840.png)

![Zrzut ekranu 2026-06-27 163840.png](Zrzuty%20ekranu/Zad%202/Zrzut%20ekranu%202026-06-27%20163840.png)

Zapytanie SQL
![Zrzut ekranu 2026-06-27 163851.png](Zrzuty%20ekranu/Zad%202/Zrzut%20ekranu%202026-06-27%20163851.png)

### Zadanie 3: 

1. Korzystając z DataFrame (w formacie CSV lub Parquet) zawierającego większe dane (np. informacje o transakcjach, sprzedaży, logach), zarejestruj go jako widok; Wyświetl wyniki i przeanalizuj je Wykonaj zapytania SQL, które obejmują: 

Przygotowano dwa powiązane ze sobą zestawy danych. Pierwszy zestaw zawiera dane transakcyjne, a drugi zestaw zawiera dane o produktach. Oba zestawy danych zostały zapisane w formacie CSV i wczytane do DataFrame. Następnie oba DataFrame zostały zarejestrowane jako tymczasowe widoki SQL.

```python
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
```

![Zrzut ekranu 2026-06-27 205301.png](Zrzuty%20ekranu/Zad%203/Zrzut%20ekranu%202026-06-27%20205301.png)


![Zrzut ekranu 2026-06-27 205308.png](Zrzuty%20ekranu/Zad%203/Zrzut%20ekranu%202026-06-27%20205308.png)

![Zrzut ekranu 2026-06-27 205312.png](Zrzuty%20ekranu/Zad%203/Zrzut%20ekranu%202026-06-27%20205312.png)

![Zrzut ekranu 2026-06-27 205319.png](Zrzuty%20ekranu/Zad%203/Zrzut%20ekranu%202026-06-27%20205319.png)

Agregacje (np. SUM, AVG, COUNT); 

Wykonano podstawowe agregacje na danych transakcyjnych. Obliczono całkowitą wartość sprzedaży jako sumę iloczynu ceny i liczby sztuk, średnią cenę produktu oraz liczbę transakcji.

```python
aggregation_result = spark.sql("""
    SELECT 
        SUM(price * quantity) AS total_price,
        AVG(price) AS avg_price,
        COUNT(*) AS transaction_count
    FROM transactions_view
""")
aggregation_result.show()
```

Wynik agregacji pokazuje, że łączna wartość sprzedaży wyniosła 56300.0, średnia cena produktu to 1380.0, a liczba transakcji wynosi 20. 

![Zrzut ekranu 2026-06-27 205326.png](Zrzuty%20ekranu/Zad%203/Zrzut%20ekranu%202026-06-27%20205326.png)


Grupowanie po jednej lub kilku kolumnach (np. GROUP BY region, product); 

Dane zostały pogrupowane według regionu sprzedaży. Dla każdego regionu obliczono całkowitą wartość sprzedaży oraz liczbę transakcji. Wyniki zostały posortowane malejąco według całkowitej wartości sprzedaży.

```python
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

```

Najwyższą sprzedaż osiągnął region North, gdzie suma sprzedaży wyniosła 28600.0. Kolejne miejsca zajęły regiony South, East oraz West.

![Zrzut ekranu 2026-06-27 205339.png](Zrzuty%20ekranu/Zad%203/Zrzut%20ekranu%202026-06-27%20205339.png)


Warunkowe filtrowanie (np. WHERE amount > 1000); 

Zapytanie wykonuje warunek WHERE, aby wybrać tylko te transakcje, których wartość (cena * ilość) przekracza 1000. Dodatkowo wynik jest posortowany malejąco według wartości transakcji.

```python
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
```

Wynik filtrowania pokazuje tylko transakcje o wartości większej niż 1000. Największą wartość ma transakcja z laptopem, gdzie cena 4500.0 i liczba sztuk 2 dają wartość 9000.0.


![Zrzut ekranu 2026-06-27 205347.png](Zrzuty%20ekranu/Zad%203/Zrzut%20ekranu%202026-06-27%20205347.png)

JOIN dwóch widoków (musisz posiadasz dwa różne zestawy danych dające się połączyć); 


Wykonano połączenie dwóch widoków SQL transactions_view i products_view na podstawie kolumny product_id. Wynik zawiera szczegóły transakcji wraz z informacjami o produkcie. Dodatkowo obliczono wartość transakcji jako iloczyn ceny i ilości, a wynik został posortowany malejąco według wartości transakcji.

```python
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
```



![Zrzut ekranu 2026-06-27 205358.png](Zrzuty%20ekranu/Zad%203/Zrzut%20ekranu%202026-06-27%20205358.png)

Grupuje wyniki według regionu oraz kategorii produktu. Dla każdej pary region-kategoria obliczono łączną wartość sprzedaży oraz liczbę transakcji.

```python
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
```

Największą wartość sprzedaży uzyskała kategoria Electronics w regionie North, gdzie suma sprzedaży wyniosła 19600.0. Widać także, że produkty elektroniczne generują większą wartość sprzedaży niż meble, co wynika głównie z wyższych cen takich produktów jak laptopy, monitory i tablety.

![Zrzut ekranu 2026-06-27 205406.png](Zrzuty%20ekranu/Zad%203/Zrzut%20ekranu%202026-06-27%20205406.png)

4. Zapisz wynik zapytania do pliku w formacie Parquet lub CSV


Na końcu zapisano wynik zapytania do pliku CSV.

```python
result_path = f"{output_dir}/region_category_sales.csv"
region_category_result.coalesce(1).write.mode("overwrite").option("header", True).csv(result_path)
```



## 3. Wnioski
* W ramach ćwiczenia uruchomiono środowisko Apache Spark z wykorzystaniem Dockera. 
* Spark poprawnie obsługuje plik w formacie Parquet oraz CSV. Format Parquet dobrze nadaje się do przechowywania danych tabelarycznych, ponieważ zachowuje strukturę kolumn i typy danych. 
* Rejestracja DataFrame jako widoku tymczasowego pozwala wykonywać zapytania SQL bezpośrednio na danych wczytanych do Sparka.
