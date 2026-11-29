# %% Lecture avec schémas explicites
import io
import json
from contextlib import redirect_stdout
from decimal import Decimal
from time import perf_counter
from pyspark.sql import functions as F, types as T
from session import start, HISTORY, REFERENCE, SILVER, EVIDENCE, save_json

spark = start("Jalon 1 - DataFrames et SQL")
sc = spark.sparkContext
order_schema = T.StructType([
    T.StructField("order_id", T.StringType()), T.StructField("restaurant_id", T.StringType()),
    T.StructField("customer_id", T.StringType()), T.StructField("city", T.StringType()),
    T.StructField("status", T.StringType()), T.StructField("amount_mad", T.DecimalType(12, 2)),
    T.StructField("items_count", T.IntegerType()), T.StructField("distance_km", T.DoubleType()),
    T.StructField("courier_id", T.StringType()), T.StructField("event_time", T.TimestampType())])
rest_schema = T.StructType([
    T.StructField("restaurant_id", T.StringType()), T.StructField("name", T.StringType()),
    T.StructField("city", T.StringType()), T.StructField("category", T.StringType()),
    T.StructField("latitude", T.DoubleType()), T.StructField("longitude", T.DoubleType())])
orders = spark.read.schema(order_schema).json(HISTORY)
restaurants = spark.read.schema(rest_schema).json(REFERENCE)
assert restaurants.select("restaurant_id").distinct().count() == restaurants.count() == 200
delivered = orders.where(F.col("status") == "DELIVERED")
order_count = orders.count()
assert order_count == 50000

# %% Comparaison des villes sur les mêmes lignes et sans cache applicatif
def measure(build_query):
    build_query().collect()
    seconds = []
    for _ in range(3):
        start_time = perf_counter()
        result = build_query().collect()
        seconds.append(perf_counter() - start_time)
    return result, seconds

def city_amounts(rows):
    return {r.city: r.ca_mad for r in rows}

cities = lambda: delivered.groupBy("city").agg(F.sum("amount_mad").alias("ca_mad"), F.count("*").alias("n"))
orders.createOrReplaceTempView("commandes")
sql = lambda: spark.sql("""SELECT city, SUM(amount_mad) AS ca_mad, COUNT(*) AS n
                   FROM commandes WHERE status = 'DELIVERED' GROUP BY city""")
sc.setJobGroup("CA_DF", "Chiffre d'affaires par ville (DataFrame)")
df_rows, df_times = measure(cities)
sql_rows, sql_times = measure(sql)
sc.setLocalProperty("spark.jobGroup.id", None)
rdd = json.loads((EVIDENCE / "02_rdd.json").read_text(encoding="utf-8"))
expected = {r["ville"]: Decimal(r["ca_mad"]) for r in rdd["villes"]}
assert city_amounts(df_rows) == city_amounts(sql_rows) == expected
for row in sorted(df_rows, key=lambda r: r.city):
    print(row)

# %% Enrichissement et rapprochement des totaux
enriched = orders.join(restaurants.select("restaurant_id", "name", "category"), "restaurant_id", "left")
enriched = enriched.withColumn("category", F.coalesce("category", F.lit("inconnue")))
categories = (enriched.where(F.col("status") == "DELIVERED").groupBy("city", "category")
              .agg(F.sum("amount_mad").alias("ca_mad"), F.count("*").alias("n")))
sc.setJobGroup("CATEGORIES", "CA par ville et catégorie après jointure")
category_rows = categories.orderBy("city", "category").collect()
sc.setLocalProperty("spark.jobGroup.id", None)
assert all(sum(r.ca_mad for r in category_rows if r.city == c) == v for c, v in expected.items())
plan = io.StringIO()
with redirect_stdout(plan):
    enriched.explain(True)
print(plan.getvalue())
(EVIDENCE / "03_explain.txt").write_text(plan.getvalue(), encoding="utf-8")
save_json("03_categories.json", [r.asDict() for r in category_rows])

# %% Distance en kilomètres : UDF Python et expression native Catalyst
def distance_band(km):
    if km is None:
        return None
    if km < 2:
        return "court"
    if km <= 5:
        return "moyen"
    return "long"

band_udf = F.udf(distance_band, T.StringType())
km = F.col("distance_km")
native = (F.when(km.isNull(), F.lit(None).cast("string")).when(km < 2, "court")
          .when(km <= 5, "moyen").otherwise("long"))
boundary = spark.createDataFrame([(1.9,), (2.0,), (5.0,), (5.1,), (None,)], ["distance_km"])
for r in boundary.select(km, native.alias("n"), band_udf(km).alias("u")).collect():
    assert r.n == r.u == distance_band(r.distance_km)
def histogram(column):
    return orders.select(column.alias("bande")).groupBy("bande").count()

py_bands, py_times = measure(lambda: histogram(band_udf(km)))
native_bands, native_times = measure(lambda: histogram(native))
assert {r.bande: r["count"] for r in py_bands} == {r.bande: r["count"] for r in native_bands}

# %% Silver : une ligne par événement, partitionnée par ville
result = enriched.withColumn("distance_band", native)
result.write.mode("overwrite").partitionBy("city").parquet(SILVER)
readback = spark.read.parquet(SILVER)
assert readback.count() == order_count
assert set(r.city for r in readback.select("city").distinct().collect()) == set(expected)
save_json("03_sql.json", {"villes": [r.asDict() for r in sorted(sql_rows, key=lambda r:r.city)],
                          "dataframe_s": df_times, "sql_s": sql_times, "udf_s": py_times,
                          "natif_s": native_times, "effectifs_distance": [r.asDict() for r in native_bands],
                          "silver_lignes": order_count, "chemin_silver": SILVER,
                          "livraisons_sans_reference": sum(r.n for r in category_rows if r.category == "inconnue")})
print("Silver vérifié :", order_count, "événements ;", len(expected), "partitions de ville.")

