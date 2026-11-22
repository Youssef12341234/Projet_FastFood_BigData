# FastFood.ma — Parties 1, 2 et 3

Déploiement local de l'environnement demandé dans la Partie 1 : Kafka en mode KRaft, Spark standalone (un Master et deux Workers), MinIO et Jupyter avec PySpark 3.5.0. Les Workers utilisent la même image Python que Jupyter afin d'éviter les incompatibilités de version Python dans les tâches PySpark.

## Prérequis

- Docker Desktop démarré ;
- Docker Compose v2 (`docker compose`).

## Démarrer l'environnement

Depuis ce dossier :

```powershell
docker compose up -d
docker compose ps
```

Le premier démarrage télécharge les images. `kafka-topic-init` crée le topic `orders` avec trois partitions et `minio-bucket-init` crée le bucket `lake`. Ces deux conteneurs d'initialisation s'arrêtent normalement après leur tâche.

## Vérifications et interfaces

- Spark Master : <http://localhost:8080> — vérifier que deux Workers sont `ALIVE`.
- MinIO Console : <http://localhost:9001> — identifiants locaux par défaut `fastfoodminio` / `fastfood-local-2026`; vérifier la présence du bucket `lake`.
- Jupyter : <http://localhost:8888> — jeton local par défaut `fastfood-local`; exécuter `notebooks/partie1_validation.ipynb`.
- Kafka depuis l'hôte : `localhost:29092`; depuis les autres conteneurs : `kafka:9092`.
- Interfaces des Workers : <http://localhost:8081> et <http://localhost:8082>.

Les identifiants par défaut sont uniquement destinés au développement local. Pour les remplacer, définir `MINIO_ROOT_USER`, `MINIO_ROOT_PASSWORD` et `JUPYTER_TOKEN` dans l'environnement avant de lancer Compose. Les ports publiés sont limités à `127.0.0.1`.

Pour vérifier le topic :

```powershell
docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:9092 --describe --topic orders
```

Pour consulter les journaux :

```powershell
docker compose logs -f spark-master spark-worker-1 spark-worker-2
```

Pour arrêter l'environnement sans supprimer ses données :

```powershell
docker compose down
```

`docker compose down -v` supprime également les données persistées dans les volumes Kafka et MinIO.

## Rapport

Le texte théorique d'une page maximum et les valeurs validées pour la Partie 1 sont dans [rapport/partie1.md](rapport/partie1.md). Le notebook [notebooks/partie1_validation.ipynb](notebooks/partie1_validation.ipynb) a été exécuté et conserve ses résultats. Les captures de Spark Master (deux Workers actifs) et de MinIO (bucket `lake`) se trouvent dans `captures/spark-master-2-workers.png` et `captures/minio-bucket-lake.png`.

## Partie 2 — RDD

Le producteur officiel mentionné par le sujet n'étant pas fourni dans les ressources accessibles, `producer.py` est un générateur local de remplacement pour le mode fichier demandé. Depuis la racine du projet, générer l'historique :

```powershell
python producer.py --mode file --n 50000
```

Le JSONL est écrit dans `data/orders_history.jsonl`. Après `docker compose up -d`, le copier dans MinIO et en récupérer une copie dans le volume partagé avec les Workers :

```powershell
docker compose run --rm --no-deps minio-bucket-init 'mc alias set local http://minio:9000 "$MINIO_ROOT_USER" "$MINIO_ROOT_PASSWORD" && mc cp /opt/fastfood-data/orders_history.jsonl local/lake/bronze/history/orders_history.jsonl && mc cp local/lake/bronze/history/orders_history.jsonl /opt/fastfood-data/orders_history_from_minio.jsonl'
```

Exécuter ensuite `notebooks/partie2_rdd.ipynb` dans Jupyter. Le notebook lit avec `sc.textFile()`, calcule le chiffre d'affaires, le panier moyen et le top 5, puis affiche le lineage et le nombre de stages. Pendant que le noyau reste actif, la Spark UI de l'application est sur <http://localhost:4040>. Les consignes et résultats sont dans [rapport/partie2.md](rapport/partie2.md) ; les captures du DAG et du fichier historique dans MinIO sont dans `captures/partie2-spark-ui-dag.png` et `captures/partie2-minio-history.png`.

## Partie 3 — Spark SQL et DataFrames

Exécuter `notebooks/partie3_dataframe_sql.ipynb` dans Jupyter. Il lit l'historique et `restaurants.json` avec des schémas explicites, compare le CA par ville en DataFrame et SQL, joint les restaurants, compare l'UDF de distance à `when/otherwise`, affiche `explain(True)` et écrit un Parquet partitionné localement sous `data/lake/silver/orders_history`. Arrêter le noyau Partie 2 après avoir enregistré ses résultats pour libérer les ressources du cluster avant le lancement.

Le référentiel restaurants officiel n'étant pas disponible, le notebook crée un référentiel synthétique déterministe de 200 IDs si `data/restaurants.json` n'existe pas; il ne remplace jamais un fichier présent. Les catégories et CA par catégorie doivent donc être considérés comme illustratifs jusqu'à réception du référentiel officiel. Après l'exécution du notebook, copier les données dans MinIO :

```powershell
docker compose run --rm --no-deps minio-bucket-init 'mc alias set local http://minio:9000 "$MINIO_ROOT_USER" "$MINIO_ROOT_PASSWORD" && mc cp /opt/fastfood-data/restaurants.json local/lake/bronze/restaurants.json && mc cp --recursive /opt/fastfood-data/lake/silver/orders_history local/lake/silver/'
```

Le dataset Parquet se trouve sous `lake/silver/orders_history/`, partitionné en `city=...`. Le rapport détaillé est dans [rapport/partie3.md](rapport/partie3.md). Les captures de la Partie 3 comprennent l'interface Spark avec le DAG développé (`captures/partie3-spark-ui-dag-expanded.png`), la sortie de `mc ls --recursive local/lake/` (`captures/partie3-mc-ls-lake.png`), les fichiers MinIO (`captures/partie3-minio-parquet.png` et `captures/partie3-minio-parquet-files.png`) et les plans `explain(True)` (`captures/partie3-explain-logical-plan.png` et `captures/partie3-explain-physical-plan.png`).

## Partie 4 — GraphFrames

Arrêter les noyaux Spark des notebooks précédents pour libérer les ressources. Installer le binding Python dans le conteneur Jupyter :

```powershell
docker compose exec jupyter python -m pip install -r /home/jovyan/work/requirements-partie4.txt
```

Exécuter ensuite `notebooks/partie4_graphframes.ipynb`. Le notebook charge le Parquet Silver, configure le paquet JVM demandé `graphframes:graphframes:0.8.3-spark3.5-s_2.12` et le dépôt Spark Packages, puis calcule degrés, PageRank, composantes, motifs et chiffre d'affaires avec `aggregateMessages`. Le premier lancement nécessite l'accès Internet au dépôt pour télécharger le JAR. Le répertoire de checkpoint est dans le volume `data` partagé par Jupyter et les Workers.

Les résultats et l'explication GraphX/GraphFrames/Pregel sont dans [rapport/partie4.md](rapport/partie4.md). Le notebook contient les classements, les exemples de motifs et la vérification d'`aggregateMessages` contre `groupBy`. Les captures des degrés, de PageRank, des composantes, des motifs/recommandations et d'`aggregateMessages` sont dans `captures/partie4-degrees.png`, `captures/partie4-pagerank.png`, `captures/partie4-components.png`, `captures/partie4-motifs-recommendation.png` et `captures/partie4-aggregate-messages.png`.
