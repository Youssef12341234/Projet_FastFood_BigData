# Partie 6 — Pipeline de production Spark-Kafka

## Pipeline

`jobs/partie6_pipeline.py` lance quatre requêtes sur le topic `orders`. Chacune a son propre checkpoint dans `lake/checkpoints/` :

```
Kafka orders ─► from_json + schéma ─► withWatermark(event_time, 10 min)
             ─► dropDuplicatesWithinWatermark(order_id, status)
             ─► jointure stream-static (broadcast restaurants) + distance_band + date
                 ├─► silver_orders_clean  : Parquet, partitionBy(city, date)        → lake/silver/orders_clean/
                 ├─► gold_kpi_city_10min  : tumbling 10 min → MERGE Delta (foreachBatch) → lake/gold/kpi_city_10min/
                 ├─► sliding_annulation   : fenêtre 10 min glissant de 5 min → console
                 └─► session_livreurs     : session_window 5 min par courier_id → console
```

1. **Dédoublonnage.** L'énoncé demande `dropDuplicates(["order_id", "status"])` combiné au watermark. En Spark 3.5, si la colonne d'événement ne fait pas partie de la clé, `dropDuplicates` garde son état indéfiniment. `dropDuplicatesWithinWatermark(["order_id", "status"])` applique la même clé, mais purge l'état derrière le watermark de 10 minutes. Le doublon simulé par le producteur (même message renvoyé) est donc supprimé.
2. **Enrichissement.** Le flux est joint (left join) au référentiel statique `lake/bronze/restaurants.json`, diffusé avec `broadcast` à chaque executor. Cela ajoute `restaurant_name`, `category` et `distance_band`, calculé avec `when/otherwise` comme en Partie 3.
3. **Silver.** Les données sont écrites en Parquet, en mode append, partitionnées par `city` et `date`.
4. **Fenêtres.**
   - Tumbling de 10 minutes par ville : nombre de commandes (`CREATED`), nombre de livraisons, nombre d'annulations et CA livré.
   - Sliding de 10 minutes glissant toutes les 5 minutes : taux d'annulation = annulées / créées.
   - Session (`session_window`, 5 minutes d'inactivité) par `courier_id` : durée de la session de travail.
5. **Gold.** Les KPI tumbling sont émis en mode `update`, puis fusionnés dans la table Delta avec `MERGE INTO ... ON city AND window_start`. Une fenêtre encore ouverte est donc mise à jour à chaque batch, sans créer de doublon.

## Résultats

Journaux : `data/logs/partie6_run1.log` à `partie6_run4.log`, vérifications `partie6_verif_*.log`.

### Silver

`lake/silver/orders_clean/` est partitionné en `city=Casablanca|Marrakech|Rabat|Tanger/date=2026-12-19` (264 fichiers par partition, 7,9 MiB au total).

### Gold (Delta) et DESCRIBE HISTORY

Extrait de la relecture batch de `lake/gold/kpi_city_10min/` (20 fenêtres au total) :

| window_start | Ville | Commandes | Livrées | Annulées | CA livré (MAD) |
|---|---|---:|---:|---:|---:|
| 16:20 | Casablanca | 947 | 851 | 108 | 222 523,33 |
| 16:20 | Marrakech | 936 | 821 | 94 | 208 313,46 |
| 16:20 | Rabat | 997 | 872 | 109 | 235 825,65 |
| 16:20 | Tanger | 981 | 893 | 101 | 237 380,96 |

`DESCRIBE HISTORY` montre une version Delta par micro-batch non vide (versions 1 à 63), toutes de type `MERGE`. La colonne `maj_batch_id` indique le dernier batch qui a modifié chaque fenêtre. Par exemple, la fenêtre 16:00 de Rabat a été mise à jour pour la dernière fois au batch 42 : elle a ensuite été fermée par le watermark.

### Fenêtre glissante (taux d'annulation)

Extrait du sink console :

| Fenêtre | Ville | Créées | Annulées | Taux |
|---|---|---:|---:|---:|
| 15:50–16:00 | Casablanca | 724 | 75 | 10,4 % |
| 15:55–16:05 | Tanger | 640 | 81 | 12,7 % |
| 15:55–16:05 | Marrakech | 640 | 71 | 11,1 % |

Les fenêtres se chevauchent : un événement de 15:57 compte à la fois dans [15:50, 16:00) et dans [15:55, 16:05). Le taux observé, autour de 10 %, correspond au taux d'annulation simulé.

### Fenêtre de session (livreurs)

En mode `append`, une session n'est écrite qu'après sa fermeture : 5 minutes sans événement, puis le passage du watermark. Extrait :

| Livreur | Ville | Début | Fin | Durée de session | Durée active | Événements |
|---|---|---|---|---:|---:|---:|
| L-RAB-03 | Rabat | 15:54:07 | 16:09:08 | 15,0 min | 10,0 min | 768 |
| L-CAS-01 | Casablanca | 15:59:43 | 16:12:38 | 12,9 min | 7,9 min | 762 |
| L-CAS-04 | Casablanca | 15:54:07 | 16:18:19 | 24,2 min | 19,2 min | 908 |

`session_window.end` = dernier événement + 5 minutes. La durée active (du premier au dernier événement) vaut donc la durée de session moins 5 minutes.

> Remarque : ajouter les colonnes `min`/`max` à cette agrégation a modifié le schéma de son état. Spark a alors refusé de repartir de l'ancien checkpoint (`Variable-length field validation error` sur `session_window`). Un changement d'agrégation avec état impose donc un nouveau checkpoint (`session_livreurs_v2`), alors que les autres requêtes ont repris normalement.

### Reprise après arrêt (offsets et consumer groups)

Protocole : arrêt du pipeline à 16:25:39, producteur maintenu, redémarrage à 16:27:50 (131 s plus tard).

| | Avant l'arrêt | Après le redémarrage |
|---|---|---|
| Dernier batch validé | `commits/52` : `{0: 12379, 1: 11997, 2: 12195}` | `commits/65` : `{0: 15379, 1: 15151, 2: 15324}` |
| Premier batch après reprise | — | batch 53 : `start = {0: 12379, 1: 11997, 2: 12195}` → `end = {0: 13307, 1: 12997, 2: 13150}` (2 883 lignes) |
| Lignes Silver | 35 550 | 44 566 |
| Doublons (order_id, status) dans Silver | 0 | 0 |
| Messages Kafka lus / doublons supprimés | 36 571 / 710 | 45 854 / 855 |
| Absents de Silver (rejetés par watermark) | 311, retard de 10,6 à 15,0 min | 433, retard de 10,4 à 15,0 min |
| Absents arrivés avec moins de 5 min de retard | 0 | 0 |

Le batch 53 commence exactement à l'offset de fin du batch 52 : rien n'est relu en double et rien n'est sauté. Les 2 883 lignes produites pendant l'arrêt sont traitées dès ce premier batch. Le contenu de `checkpoints/silver_orders_clean/offsets/53` est la ligne `{"orders":{"2":13150,"1":12997,"0":13307}}`, précédée des métadonnées du batch (watermark, configuration).

Sortie de `kafka-consumer-groups.sh --describe --group fastfood-partie6-silver` pendant l'exécution :

```
Consumer group 'fastfood-partie6-silver' has no active members.
GROUP                   TOPIC  PARTITION  CURRENT-OFFSET  LOG-END-OFFSET  LAG
fastfood-partie6-silver orders 0          13337           13361           24
fastfood-partie6-silver orders 1          13030           13057           27
fastfood-partie6-silver orders 2          13185           13217           32
```

`CURRENT-OFFSET` correspond à l'offset de fin du batch 54 dans le checkpoint (`{0: 13337, 1: 13030, 2: 13185}`), et `LAG` correspond aux messages arrivés depuis, qui seront traités au batch suivant. Le groupe n'a « pas de membre actif » parce que Spark lit les partitions en mode `assign`, sans s'enregistrer comme membre d'un groupe. Avant l'ajout de la recopie, `kafka-consumer-groups.sh --list` ne montrait d'ailleurs aucun groupe : c'est la preuve que la reprise ne dépend que du checkpoint.

## Exactly-once

Le pipeline garantit l'exactly-once de bout en bout grâce à trois éléments :

- **Source rejouable.** Kafka conserve les messages et chaque message est identifié par (partition, offset). Spark peut relire exactement une plage d'offsets.
- **Checkpoint.** Avant chaque micro-batch N, Spark écrit dans `offsets/N` la plage d'offsets qu'il va traiter. Après l'écriture du résultat, il écrit `commits/N`. L'état des agrégations et du dédoublonnage est aussi sauvegardé dans `state/`. Après une panne, un batch qui a un fichier `offsets/N` mais pas de `commits/N` est rejoué avec exactement les mêmes offsets.
- **Sink idempotent ou transactionnel.**
  - Le sink fichier Parquet tient un journal `_spark_metadata` : un fichier n'est visible que si son batch est validé, donc un batch rejoué ne produit pas de doublon.
  - Delta Lake valide chaque écriture par une transaction atomique dans `_delta_log`.
  - Le `MERGE` sur la clé (ville, début de fenêtre) est idempotent : rejouer le batch N réécrit les mêmes valeurs.

Un sink **console** n'offre pas cette garantie. Il écrit dès le calcul, sans transaction ni moyen d'annuler ce qui est déjà affiché. Si le driver tombe après l'affichage mais avant `commits/N`, le batch rejoué est affiché une deuxième fois. Le résultat est donc au mieux at-least-once.

Les offsets de Structured Streaming ne sont **pas** commités dans Kafka : la reprise repose uniquement sur le checkpoint. `kafka-consumer-groups.sh --describe` ne montre donc rien pour les consommateurs internes de Spark. Pour pouvoir comparer, le job recopie, après chaque batch Silver validé, l'offset de fin dans le groupe `fastfood-partie6-silver` (classe `KafkaGroupReporter`). Cette recopie sert uniquement au suivi, et le checkpoint reste la référence.
