# Partie 2 — Traitement batch avec SparkCore (RDD)

## Historique et source

Le fichier du producteur fourni avec le cours et son lien de téléchargement n'étaient pas disponibles. Le fichier `producer.py` de ce projet est donc un générateur local de remplacement, compatible avec la commande demandée et les champs d'événement de l'énoncé ; il ne s'agit pas du générateur officiel. La commande `python producer.py --mode file --n 50000` a créé exactement 50 000 lignes JSON dans `data/orders_history.jsonl` (11 322 869 octets). Ce fichier a été copié dans MinIO sous `lake/bronze/history/orders_history.jsonl`, puis rapatrié dans le volume partagé par Jupyter et les Workers. Le RDD lit cette copie avec `sc.textFile("file:///opt/fastfood-data/orders_history_from_minio.jsonl")`.

## Résultats

Après `json.loads` et le filtre `status == "DELIVERED"`, 39 045 commandes sont livrées.

| Ville | Chiffre d'affaires (MAD) | Panier moyen (MAD) | Commandes livrées |
|---|---:|---:|---:|
| Agadir | 1 744 833,79 | 262,82 | 6 639 |
| Casablanca | 1 721 761,53 | 265,21 | 6 492 |
| Fes | 1 722 413,71 | 263,77 | 6 530 |
| Marrakech | 1 692 246,49 | 262,36 | 6 450 |
| Rabat | 1 708 352,25 | 262,22 | 6 515 |
| Tanger | 1 693 779,19 | 263,87 | 6 419 |

Le panier moyen est calculé en agrégeant ensemble, pour chaque ville, la somme des montants et le nombre de commandes avec un seul `reduceByKey`.

| Rang | Restaurant | Commandes livrées |
|---:|---|---:|
| 1 | R-137 | 228 |
| 2 | R-119 | 226 |
| 3 | R-114 | 224 |
| 4 | R-186 | 223 |
| 5 | R-134 | 222 |

## Lineage, actions et stages

`map`, `filter` et `reduceByKey` sont des transformations paresseuses ; elles construisent le calcul sans le déclencher. `count`, `collect` et `takeOrdered` sont les actions utilisées et déclenchent des jobs Spark. `toDebugString()` affiche le lineage, dont un `ShuffledRDD` créé par le `reduceByKey` du chiffre d'affaires.

Spark UI a observé quatre jobs réussis et sept stages distincts : un stage pour le comptage des commandes livrées, puis deux stages pour chacune des trois agrégations avec shuffle. Le shuffle redistribue les paires par clé entre partitions ; le `reduceByKey` combine d'abord localement les valeurs de même clé, ce qui réduit les données échangées. Le DAG et le détail des stages du job de chiffre d'affaires sont conservés dans `captures/partie2-spark-ui-dag.png`. La présence du fichier dans MinIO est visible dans `captures/partie2-minio-history.png`.

Le lineage mémorise les dépendances des RDD. En cas de perte d'une partition, Spark peut la recalculer depuis les données source et les transformations nécessaires plutôt que de conserver chaque résultat intermédiaire.
