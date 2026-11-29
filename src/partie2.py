# %% Lecture du Bronze et sélection des livraisons
import json
from decimal import Decimal
from operator import add
from time import perf_counter
from session import start, HISTORY, EVIDENCE, save_json

spark = start("Jalon 1 - RDD")
sc = spark.sparkContext
events = sc.textFile(HISTORY).map(json.loads)
event_count = events.count()
assert event_count == 50000, event_count
delivered = events.filter(lambda e: e["status"] == "DELIVERED")

# %% Une seule réduction pour le chiffre d'affaires et le panier moyen
def add_pairs(left, right):
    return left[0] + right[0], left[1] + right[1]

pairs = delivered.map(lambda e: (e["city"], (Decimal(str(e["amount_mad"])), 1)))
totals = pairs.reduceByKey(add_pairs)
def collect_metrics():
    return sorted(pairs.reduceByKey(add_pairs).collect())

collect_metrics()  # Préchauffage
times = []
sc.setJobGroup("CA_RDD", "Chiffre d'affaires par ville (RDD)")
for _ in range(3):
    t0 = perf_counter()
    city_values = collect_metrics()
    times.append(perf_counter() - t0)
sc.setLocalProperty("spark.jobGroup.id", None)
city_table = [{"ville": city, "ca_mad": str(total), "livraisons": n,
               "panier_moyen_mad": str((total / n).quantize(Decimal("0.01")))}
             for city, (total, n) in city_values]
for row in city_table:
    print(row)

# %% Classement et dépendances
top5 = (delivered.map(lambda e: (e["restaurant_id"], 1)).reduceByKey(add)
        .takeOrdered(5, key=lambda item: (-item[1], item[0])))
lineage = totals.toDebugString().decode("utf-8")
print(top5)
print(lineage)
(EVIDENCE / "02_lineage.txt").write_text(lineage, encoding="utf-8")
save_json("02_rdd.json", {"evenements": event_count, "villes": city_table,
                          "top5": top5, "secondes": times})

