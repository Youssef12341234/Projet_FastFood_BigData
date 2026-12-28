# Soutenance — démonstration en direct (10 minutes)

## Avant d'entrer dans la salle (15 minutes avant)

```bash
docker compose up -d
```

```bash
curl -s http://127.0.0.1:8080/json/ | grep -c ALIVE
```

Le résultat doit être `2` (deux Workers). Ouvrir à l'avance dans le navigateur :

- Spark Master : <http://localhost:8080>
- MinIO : <http://localhost:9001> (`fastfoodminio` / `fastfood-local-2026`), bucket `lake`
- Spark UI du job : <http://localhost:4040> (disponible une fois le job lancé)

Préparer **trois terminaux** dans le dossier du projet. Lancer le producteur dès maintenant (terminal 1), pour que le watermark ait déjà des retards de plus de 10 minutes à montrer :

```bash
docker compose run --rm producer --mode kafka --rate 20
```

Plan de secours, si Internet ou Docker posent problème : toutes les sorties de référence sont dans `captures/` et `data/logs/`.

## Déroulé minuté

| Temps | Action | Ce qu'on dit |
|---|---|---|
| 0:00 – 1:00 | Spark Master (2 Workers), puis le schéma `producer → Kafka → Spark → MinIO` | Architecture : Driver dans Jupyter, Master comme Cluster Manager, 2 Workers avec 2 cœurs chacun. Medallion Bronze/Silver/Gold. |
| 1:00 – 2:00 | Terminal 1 : lignes `[RETARD]` et `[DOUBLON]` du producteur | Cycle CREATED → PICKED_UP → DELIVERED, ou CREATED → CANCELLED, environ 5 % de retards jusqu'à 15 minutes, environ 2 % de doublons, clé Kafka = `order_id`. |
| 2:00 – 4:30 | Terminal 2 : Partie 5 (commande ci-dessous) | Table infinie, micro-batch toutes les 15 s, `append` contre `complete`, Bronze en JSON brut avec partition et offset. Montrer une ligne `[WATERMARK] ... rejetees_car_trop_en_retard=N`. |
| 4:30 – 7:30 | Terminal 2 : Partie 6 ; navigateur : onglet *Structured Streaming* de la Spark UI | 4 requêtes, chacune avec son checkpoint. Dédoublonnage avec watermark, jointure broadcast, 3 fenêtres. Gold = MERGE Delta idempotent. |
| 7:30 – 9:00 | Ctrl+C sur la Partie 6, attente, relance, puis `kafka-consumer-groups` | Le premier batch reprend à l'offset de `commits/N` et rattrape le retard. La reprise ne dépend que du checkpoint, pas de Kafka. |
| 9:00 – 10:00 | Terminal 3 : vérification | 0 doublon dans Silver, absents tous rejetés par le watermark, `DESCRIBE HISTORY`. Conclusion sur l'exactly-once. |

Partie 5 (terminal 2, environ 2 minutes) :

```bash
docker compose exec jupyter bash /home/jovyan/jobs/submit.sh /home/jovyan/jobs/partie5_streaming.py --duration 150
```

Partie 6 (terminal 2) :

```bash
docker compose exec jupyter bash /home/jovyan/jobs/submit.sh /home/jovyan/jobs/partie6_pipeline.py --duration 900
```

Pendant que la Partie 6 tourne (terminal 3) :

```bash
docker compose exec kafka /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server kafka:9092 --describe --group fastfood-partie6-silver
```

Après l'arrêt (Ctrl+C) puis la relance de la Partie 6 : repérer la première ligne `[PROGRESS] silver_orders_clean` après `[START]`. Son `start=` doit être égal au `end=` du dernier batch avant l'arrêt.

Vérification finale (terminal 3, après avoir arrêté la Partie 6, car les deux jobs se partagent les 4 cœurs) :

```bash
docker compose exec jupyter bash /home/jovyan/jobs/submit.sh /home/jovyan/jobs/partie6_verification.py
```

## Questions probables et réponses courtes

**Pourquoi Spark plutôt que MapReduce ?** MapReduce écrit sur le disque entre chaque étape et ne fait que du batch. Spark enchaîne les étapes dans un DAG en mémoire, et le même moteur fait le batch (Parties 2 à 4) et le streaming (Parties 5 et 6).

**Transformation et action ?** `map`, `filter` et `reduceByKey` sont paresseuses et construisent le lineage. `count`, `collect` et `take` déclenchent un job. `reduceByKey` provoque un shuffle, donc un nouveau stage.

**Pourquoi `when/otherwise` est plus rapide qu'une UDF ?** L'UDF Python est opaque pour Catalyst et oblige à sérialiser les données entre la JVM et Python. L'expression native est optimisée et compilée par Tungsten (3,4 s contre 6,3 s).

**BroadcastHashJoin ?** Le référentiel des restaurants (200 lignes) est copié sur chaque executor, ce qui évite le shuffle des commandes.

**PageRank contre top des commandes ?** Le top des commandes mesure le volume, `inDegree` compte les clients distincts, et PageRank mesure l'importance dans la structure du graphe. Ces trois classements diffèrent.

**Que devient un événement en retard de 15 minutes ?** Son `event_time` est sous le watermark (max − 10 min). Il est rejeté par les opérateurs avec état (agrégation, dédoublonnage) et compté dans `numRowsDroppedByWatermark`, mais il reste dans Bronze. Nuance : une agrégation fenêtrée compare le watermark à la **fin de la fenêtre**, donc un événement peut encore passer si sa fenêtre n'est pas fermée.

**Pourquoi `dropDuplicatesWithinWatermark` ?** C'est la version Spark 3.5 de `dropDuplicates(["order_id","status"])` combiné au watermark. Avec un simple `dropDuplicates` sans colonne de temps dans la clé, l'état n'est jamais purgé et grossit indéfiniment.

**append, update, complete ?** `append` écrit les lignes définitives. `update` écrit les lignes modifiées (c'est ce qu'utilise Gold avec MERGE). `complete` réécrit toute la table à chaque batch.

**Micro-batch contre continu ?** Le micro-batch a une latence d'environ une seconde, accepte toutes les opérations et garantit l'exactly-once. Le mode continu atteint quelques millisecondes, mais ne permet pas d'agrégation et ne garantit que l'at-least-once.

**Comment est garanti l'exactly-once ?** Trois éléments : Kafka est rejouable grâce aux offsets ; le checkpoint écrit `offsets/N` avant le batch et `commits/N` après ; le sink est transactionnel (journal `_spark_metadata` pour Parquet, `_delta_log` pour Delta, MERGE idempotent). La console n'a pas de transaction : un batch rejoué est réaffiché.

**Pourquoi le consumer group n'a « pas de membre actif » ?** Spark lit les partitions en mode `assign` et ne commite rien dans Kafka. Le job recopie ses offsets dans `fastfood-partie6-silver` uniquement pour le suivi. Le `CURRENT-OFFSET` affiché est égal au dernier `commits/N` du checkpoint.

**L'Id de requête dans la Spark UI ?** L'`Id` reste le même entre deux redémarrages, car il est stocké dans `checkpoints/.../metadata`. Le `RunId` change à chaque lancement.

**Pourquoi un nouveau checkpoint pour les sessions ?** Ajouter `min`/`max` à l'agrégation a changé le schéma de son état. Spark refuse alors de reprendre l'ancien état, donc tout changement d'opérateur avec état impose un nouveau checkpoint.

**Pourquoi Delta Lake pour Gold ?** Il apporte les transactions ACID, `MERGE`, l'historique des versions (`DESCRIBE HISTORY`) et le time travel, ce que Parquet seul n'offre pas.

## Chiffres à connaître

- Jalon 1 : 50 000 commandes dont 39 045 livrées ; graphe de 9 999 sommets et 38 674 arêtes, avec 1 composante connexe.
- Flux : environ 20 événements/s, 3 partitions, micro-batch de 15 s (Partie 5) et de 30 s (Partie 6).
- Reprise : arrêt de 131 s, le batch 53 rattrape 2 883 lignes ; Silver contient 44 566 lignes, 0 doublon, et 855 doublons Kafka ont été supprimés.
- Gold : 63 versions MERGE ; taux d'annulation d'environ 10 %.
