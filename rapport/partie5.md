# Partie 5 — Structured Streaming depuis Kafka

## Mise en place

Le producteur `producer.py --mode kafka --rate 20` publie environ 20 événements par seconde dans le topic `orders` (3 partitions). La clé de chaque message est l'`order_id`, donc tous les événements d'une même commande vont dans la même partition. Le job `jobs/partie5_streaming.py` lance quatre requêtes sur le même flux. Chaque micro-batch a lieu toutes les 15 secondes (`trigger(processingTime="15 seconds")`).

1. `spark.readStream.format("kafka")` sur le topic `orders`.
2. La colonne `value` est convertie avec `from_json(value, ORDER_SCHEMA)`, le `StructType` explicite de la Partie 3. `event_time` est converti en timestamp.
3. **`console_brut`** : sink console en `outputMode("append")`. Chaque batch affiche seulement les nouvelles lignes.
4. **`bronze_orders_raw`** : le message brut (clé, `value` JSON, topic, partition, offset, horodatage Kafka) est écrit en JSON dans `lake/bronze/orders_raw/`, avec son checkpoint `lake/checkpoints/partie5_bronze_orders_raw`.
5. **`compte_ville_statut`** : `groupBy("city", "status").count()` en `outputMode("complete")`. La table de résultat entière est réaffichée à chaque batch.
6. **`watermark_5min`** : `withWatermark("event_time", "10 minutes")` puis un comptage par fenêtre de 5 minutes et par ville, en mode `update`. Le journal `[WATERMARK]` affiche à chaque batch le `max_event_time`, le watermark et le nombre de lignes rejetées (`numRowsDroppedByWatermark`).

## Résultats

Deux exécutions de 4 minutes ont été faites (journaux `data/logs/partie5_run1.log` et `partie5_run2.log`). Chacune compte environ 16 micro-batches par requête, soit 51 blocs `Batch: N` affichés en console. Chaque batch de 15 s contient de 281 à 304 lignes, soit environ 19,5 événements/s.

Extrait du sink console `append` (batch 6 de la seconde exécution) :

```
|order_id         |city      |status   |amount_mad|courier_id|event_time         |kafka_partition|kafka_offset|
|ORD-191554-016557|Marrakech |PICKED_UP|109.83    |L-MAR-04  |2026-12-19 16:35:44|2              |16222       |
|ORD-191554-015936|Tanger    |DELIVERED|229.2     |L-TAN-04  |2026-12-19 16:35:45|2              |16223       |
|ORD-191554-017152|Casablanca|CREATED  |458.07    |L-CAS-03  |2026-12-19 16:35:45|2              |16227       |
```

Comptage par ville et statut en mode `complete` (dernier batch, depuis le démarrage de la requête) :

| Ville | CREATED | PICKED_UP | DELIVERED | CANCELLED |
|---|---:|---:|---:|---:|
| Casablanca | 393 | 372 | 352 | 33 |
| Marrakech | 352 | 334 | 331 | 39 |
| Rabat | 366 | 313 | 357 | 38 |
| Tanger | 388 | 361 | 358 | 35 |

La couche Bronze `lake/bronze/orders_raw/` contient 134 fichiers JSON (19 MiB) : chaque ligne garde la clé, le JSON d'origine, la partition et l'offset Kafka. Le sink Bronze a aussi un checkpoint, ce qui permet de vérifier la reprise. Au second lancement, son premier batch a lu 19 998 messages, c'est-à-dire ceux produits pendant l'arrêt, plafonnés par `maxOffsetsPerTrigger`. Le batch suivant en a lu 1 917, puis la lecture est revenue au rythme normal (environ 290).

## Ce que devient un événement en retard de 15 minutes

Le watermark vaut `max(event_time vu jusqu'au batch précédent) − 10 minutes`. Un événement dont l'`event_time` est plus ancien que ce watermark est **ignoré** par les opérateurs avec état (agrégation fenêtrée, dédoublonnage). Il est compté dans `numRowsDroppedByWatermark` et ne modifie plus aucune fenêtre, car Spark a déjà fermé ces fenêtres et purgé leur état. Avec un flux continu, un événement en retard de 15 minutes a toujours un `event_time` environ 5 minutes avant le watermark : il est donc rejeté.

En revanche, les sinks **sans état** le conservent. On le retrouve dans la couche Bronze et dans la console `append`, parce que le watermark ne filtre que les opérateurs avec état. Un événement en retard de moins de 10 minutes est encore accepté et met à jour sa fenêtre.

**Exemple tiré des journaux.** Le producteur a enregistré :

```
[RETARD] ORD-191554-011692 CREATED   event_time=2026-12-19T16:21:58Z arrive avec 14.9 min de retard
```

Dans Bronze, ce message est en partition 1, offset 16476, avec un horodatage Kafka de `16:36:55.738`. Il a été lu dans le batch 10 de la requête `watermark_5min` :

```
[WATERMARK] batch=10 lignes=295 max_event_time=2026-12-19T16:36:59.000Z watermark=2026-12-19T16:26:44.000Z rejetees_car_trop_en_retard=4
```

Sa fenêtre [16:20, 16:25) se termine avant le watermark 16:26:44. Elle est donc fermée et son état est purgé : l'événement fait partie des 4 lignes rejetées de ce batch, et le comptage de Casablanca pour 16:20–16:25 n'est plus modifié. Au cours de cette exécution, 1 à 4 lignes ont été rejetées par batch à partir du batch 5, ce qui correspond aux environ 5 % d'événements retenus jusqu'à 15 minutes par le producteur.

Cas limite observé : `ORD-191554-010776 PICKED_UP` (`event_time` 16:20:13, 14,9 min de retard) est arrivé à 16:35:10, alors que le watermark valait 16:24:59. Pour une agrégation fenêtrée, Spark compare le watermark à la **fin de la fenêtre** (16:25) et non à l'`event_time`. Cette fenêtre était encore ouverte d'une seconde, et l'événement a donc été compté. En revanche, le dédoublonnage de la Partie 6 compare directement l'`event_time` au watermark : il rejette ce type d'événement (voir `rapport/partie6.md`).

## Modèle et modes de sortie

- **Source → transformation → sink.** Structured Streaming traite le flux comme une **table infinie** : chaque message Kafka ajoute une ligne. La requête est écrite comme une requête batch sur cette table. À chaque déclenchement, Spark calcule de façon incrémentale ce qui change avec les nouvelles lignes, puis écrit le résultat dans le sink.
- **Micro-batch et continu.**
  - `trigger(processingTime="15 seconds")` découpe le flux en petits jobs batch. La latence est de l'ordre de la seconde, avec toutes les opérations disponibles (agrégations, jointures, watermark) et l'exactly-once grâce au checkpoint.
  - `trigger(continuous="1 second")` (expérimental) utilise des tâches longues qui traitent chaque message dès son arrivée, avec une latence de quelques millisecondes. En contrepartie, seules les projections et les filtres sont permis (pas d'agrégation), et la garantie est at-least-once.
- **Modes de sortie.**
  - `append` : seules les nouvelles lignes définitives sont écrites (flux brut, ou fenêtre fermée par le watermark).
  - `update` : seules les lignes du résultat modifiées depuis le dernier batch sont écrites.
  - `complete` : toute la table de résultat est réécrite à chaque batch. C'est réservé aux agrégations, et l'état n'est jamais purgé.
