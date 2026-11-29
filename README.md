# Plateforme SaaS multi-tenant — Jalon 1

**Saad Ait Hamida et Dikra Zizoune · 5IASDRG4 · EMSI · Écosystème Big Data 2 · 29 novembre 2026**

Le jalon couvre le cluster, l’analyse RDD et l’analyse DataFrame/SQL. Les parties 1 à 3 du guide SaaS prescrivent les événements de commandes et le référentiel de restaurants du jeu FastFood. Le producteur et le référentiel fournis par le cours sont conservés dans `data/`.

## Résultats obtenus

Les trois API retrouvent **2 338 884,00 MAD** sur **15 672 événements DELIVERED**. La source contient 15 354 commandes livrées distinctes. Les répétitions du statut de livraison représentent 48 776,00 MAD. La couche Silver conserve les **50 000 événements** avec leur catégorie de restaurant et leur classe de distance. Les fichiers Parquet sont répartis entre Casablanca, Marrakech, Rabat et Tanger.

| Fichier ou dossier | Contenu |
|---|---|
| [`Rapport_Jalon1_Ait_Hamida_Zizoune.pdf`](Rapport_Jalon1_Ait_Hamida_Zizoune.pdf) | Rapport, résultats, interprétation des mesures et annexes de preuve |
| `notebooks/` | Trois notebooks avec le code et les sorties de calcul enregistrées |
| `src/` | Les trois parties sous forme de scripts PySpark et leur configuration commune |
| `preuves/01_*` | Services Compose, session, [bucket lake](preuves/01_console_minio.png), [deux workers actifs](preuves/01_master.png), topic Kafka |
| `preuves/02_*` | CA, panier moyen, top 5, lineage, [DAG et stages RDD](preuves/02_dag.png) |
| `preuves/03_*` | CA par catégorie, timings, [DAG et stages SQL](preuves/03_dag.png), [plan de jointure](preuves/03_explain.png), [inventaire `mc`](preuves/03_lake.png), [partitions Silver](preuves/03_minio_partitions.png), [fichiers Parquet](preuves/03_minio_parquet.png) |
| `src/verification.py`, `preuves/controle_independant.json` | Contrôle du JSONL et de l’export Parquet avec PyArrow, effectifs et SHA-256 |
| `resultats/silver/orders_history/` | Copie des objets Parquet écrits dans MinIO, avec les partitions par ville |
| `docker-compose.yml`, `Dockerfile`, `relancer.ps1` | Déploiement local reproductible et exécution des parties 1 à 3 |

## Conditions des mesures

La validation Docker Compose utilise Spark 3.5.7 en mode standalone à `spark://spark-master:7077` avec **un master et deux workers distincts**, un cœur et 1 Gio par worker, et 640 Mio par executor. Kafka 3.9.1 tourne en KRaft. MinIO Community `RELEASE.2025-10-15T17-29-55Z` et le client `mc` `RELEASE.2025-08-13T08-35-41Z` proviennent de paquets conda-forge dont la construction vérifie les sommes SHA-256. L’image Spark/Jupyter utilise Python 3.11, Java 17, JupyterLab 4.4.9, Hadoop AWS 3.3.4 et le SDK AWS Java 1.12.262.

## Reproduire le jalon sous Windows

Installer Git et Docker Desktop avec le moteur de conteneurs Linux. Ouvrir PowerShell à la racine du projet et exécuter :

```powershell
.\relancer.ps1
```

Le script crée le fichier local `.env` avec un mot de passe aléatoire lors du premier démarrage, construit l’image Spark, régénère le JSONL avec la graine 42, démarre les six services et initialise le stockage avec le client mc. Il crée le topic `orders` à trois partitions, vérifie l’enregistrement des deux workers, puis exécute les parties 1, 2 et 3 dans le conteneur Jupyter. Chaque passage conserve ses résultats chiffrés et preuves textuelles dans un sous-dossier horodaté de `preuves/`. Le préfixe Silver est reconstruit à partir du même historique.

- Spark Master UI : `http://localhost:8080`
- Console MinIO : `http://localhost:9001` (identifiants du fichier local `.env`)
- JupyterLab : `http://localhost:8888`. Récupérer le lien de connexion local avec `docker compose exec jupyter jupyter server list`.
- Spark UI de l’application active : `http://localhost:4040`, pendant que la SparkSession du notebook est ouverte.

Pour réaliser les manipulations en Jupyter après le déploiement, ouvrir les trois notebooks dans l’ordre. Exécuter les cellules de chaque partie, consulter l’onglet **Jobs**, choisir le job du groupe **CA_RDD** ou **CATEGORIES**, puis déplier **DAG Visualization** avant d’exécuter la cellule `spark.stop()`. Les captures et sorties de référence figurent dans `preuves/`.

Pour relire le stockage et contrôler l’export livré après avoir régénéré le JSONL, exécuter depuis la racine du dépôt :

```powershell
docker compose exec jupyter mc ls --recursive local/lake/
python -m pip install pyarrow
python src/verification.py
```

Pour arrêter le projet en conservant les volumes de données :

```powershell
docker compose stop
```

## Conventions de calcul

- Le filtre `DELIVERED` s’applique aux indicateurs de CA et au classement. Le PDF distingue le cumul des événements et celui des commandes uniques. Les montants sont manipulés en décimal.
- Le référentiel est joint à gauche. Les références absentes reçoivent la catégorie « inconnue », ce qui conserve le CA de chaque ville.
- Distance en kilomètres : court pour moins de 2, moyen de 2 à 5 bornes incluses, long au-delà de 5. La valeur nulle reste nulle.
- Les temps sont trois mesures murales après préchauffage. Le calcul natif et l’UDF produisent les mêmes effectifs. Les timings dépendent de la machine et de la participation effective des executors.

Dépôt prévu pour le rendu : https://github.com/yPMDD/multi-tenant-saas-data-engineering
