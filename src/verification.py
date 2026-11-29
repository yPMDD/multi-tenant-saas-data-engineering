"""Vérifie les résultats batch à partir du JSONL et de l'export Parquet."""
import argparse
import hashlib
import json
from collections import Counter, defaultdict
from decimal import Decimal
from pathlib import Path

import pyarrow.dataset as ds


def verify(history, reference, silver, evidence):
    def result(name):
        return json.loads((evidence / name).read_text(encoding="utf-8"))

    restaurants = {
        row["restaurant_id"]: row["category"]
        for row in map(json.loads, reference.read_text(encoding="utf-8").splitlines())
    }
    raw = history.read_bytes()
    events = [json.loads(line, parse_float=Decimal) for line in raw.splitlines()]
    delivered = [event for event in events if event["status"] == "DELIVERED"]
    cities = Counter(event["city"] for event in events)
    deliveries = Counter(event["city"] for event in delivered)
    ranking = Counter(event["restaurant_id"] for event in delivered)
    totals = defaultdict(Decimal)
    categories = defaultdict(Decimal)
    unique = {}
    for event in delivered:
        city = event["city"]
        amount = event["amount_mad"]
        totals[city] += amount
        categories[city, restaurants.get(event["restaurant_id"], "inconnue")] += amount
        unique.setdefault(event["order_id"], amount)

    rdd = result("02_rdd.json")
    sql = result("03_sql.json")
    assert len(events) == rdd["evenements"] == sql["silver_lignes"] == 50_000
    assert len(restaurants) == 200
    assert totals == {row["ville"]: Decimal(row["ca_mad"]) for row in rdd["villes"]}
    assert totals == {row["city"]: Decimal(row["ca_mad"]) for row in sql["villes"]}
    assert deliveries == {row["ville"]: row["livraisons"] for row in rdd["villes"]}
    assert deliveries == {row["city"]: row["n"] for row in sql["villes"]}
    top_five = sorted(ranking.items(), key=lambda item: (-item[1], item[0]))[:5]
    assert [list(item) for item in top_five] == rdd["top5"]
    assert categories == {
        (row["city"], row["category"]): Decimal(row["ca_mad"])
        for row in result("03_categories.json")
    }

    def band(km):
        if km is None:
            return None
        if km < 2:
            return "court"
        return "moyen" if km <= 5 else "long"

    bands = Counter(band(event["distance_km"]) for event in events)
    assert bands == {row["bande"]: row["count"] for row in sql["effectifs_distance"]}
    columns = ["order_id", "status", "city", "restaurant_id", "amount_mad", "category", "distance_band"]
    table = ds.dataset(silver, format="parquet", partitioning="hive").to_table(columns=columns)
    source_rows = Counter(
        (event["order_id"], event["status"], event["city"], event["restaurant_id"], event["amount_mad"],
         restaurants.get(event["restaurant_id"], "inconnue"), band(event["distance_km"]))
        for event in events
    )
    assert source_rows == Counter(tuple(row[c] for c in columns) for row in table.to_pylist())
    revenue = sum(totals.values())
    return {
        "evenements": len(events), "sha256": hashlib.sha256(raw).hexdigest(),
        "doublons_order_id_status": len(events) - len({(e["order_id"], e["status"]) for e in events}),
        "livraisons": len(delivered), "livraisons_uniques": len(unique),
        "ca_evenements": str(revenue), "ca_livraisons_uniques": str(sum(unique.values())),
        "surplus_doublons_mad": str(revenue - sum(unique.values())), "categories": len(categories),
        "controle_parquet": table.num_rows, "villes": sorted(cities),
        "lignes_par_ville": dict(sorted(cities.items())),
    }


if __name__ == "__main__":
    root = Path(__file__).resolve().parents[1]
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--preuves", type=Path, default=root / "preuves")
    parser.add_argument("--silver", type=Path, default=root / "resultats/silver/orders_history")
    args = parser.parse_args()
    output = verify(root / "data/orders_history.jsonl", root / "data/restaurants.json", args.silver, args.preuves)
    payload = json.dumps(output, ensure_ascii=False, indent=2) + "\n"
    (args.preuves / "controle_independant.json").write_text(payload, encoding="utf-8")
    print(payload, end="")
