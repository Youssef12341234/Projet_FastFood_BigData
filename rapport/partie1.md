# Partie 1 — Mise en place du cluster et positionnement

## Architecture déployée

Docker Compose démarre Kafka en mode KRaft, un Spark Master, deux Spark Workers, MinIO et Jupyter avec PySpark 3.5.0. La validation du 15 novembre 2026 confirme une SparkSession en Spark 3.5.0, connectée à `spark://spark-master:7077`, avec l'application `fastfood-partie1-validation` et `sc.defaultParallelism = 2`. Le topic Kafka `orders` possède trois partitions et le bucket MinIO `lake` est créé au démarrage. Les captures des deux Workers actifs et du bucket sont dans `captures/spark-master-2-workers.png` et `captures/minio-bucket-lake.png`.

## Rôles des composants Spark

Le **Driver** exécute l'application PySpark : il construit le plan de calcul, découpe le travail en tâches et suit leur exécution. Les **Executors** sont les processus de calcul lancés sur les Workers ; ils exécutent les tâches qui leur sont affectées et peuvent conserver des données en mémoire. Le **Cluster Manager** de ce déploiement est le Spark Master en mode standalone : il enregistre les Workers et attribue les ressources demandées par l'application. Le **SparkContext**, créé et géré par la SparkSession, représente la connexion du Driver au cluster ; il communique avec le Master et coordonne l'exécution distribuée. Le Master n'est donc pas le Driver : le notebook Jupyter héberge le Driver, tandis que le Master gère les ressources du cluster.

## Pourquoi Spark plutôt que MapReduce ?

1. **Moins d'entrées-sorties intermédiaires.** MapReduce matérialise généralement les résultats entre les étapes sur le disque, ce qui ajoute de la latence. Spark peut enchaîner les opérations dans un DAG et conserver des données en mémoire. C'est utile pour les analyses successives des commandes et des indicateurs par ville.
2. **Un modèle moins limité au batch disque-à-disque.** Les traitements MapReduce classiques ont une latence inadaptée au suivi fréquent d'événements. Spark propose dans le même écosystème le traitement batch, les API structurées et Structured Streaming ; cela correspond à l'évolution prévue du projet, de l'analyse historique des commandes vers le suivi continu des commandes Kafka.

Le notebook `notebooks/partie1_validation.ipynb` contient la cellule exécutée et ses résultats observés.
