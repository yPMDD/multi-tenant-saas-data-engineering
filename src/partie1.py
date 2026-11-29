# %% Session distribuée
from session import start, save_json
spark = start("Jalon 1 - Cluster")
sc = spark.sparkContext
parameters = {"version": spark.version, "master": sc.master, "application": sc.appName,
              "parallelisme_par_defaut": sc.defaultParallelism, "application_id": sc.applicationId}
print(parameters)
# %% Contrôle distribué
total = sc.parallelize([1, 2, 3, 4], 4).sum()
assert total == 10
save_json("01_session.json", dict(parameters, somme_test=total))
print("Somme de contrôle :", total)

