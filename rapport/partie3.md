# Partie 3 — Spark SQL et DataFrames

## Données et schémas

Le notebook lit `orders_history_from_minio.jsonl` et `restaurants.json` avec des `StructType` explicites, sans inférence. L'historique contient 50 000 commandes. Aucun référentiel officiel `restaurants.json` n'était disponible dans le projet ou dans MinIO : un référentiel déterministe synthétique de 200 restaurants (IDs `R-001` à `R-200`) a donc été créé pour rendre la jointure exécutable. Il est enregistré dans MinIO sous `lake/bronze/restaurants.json`. Les noms, catégories et résultats par catégorie ci-dessous sont illustratifs; ils devront être recalculés avec le référentiel officiel s'il est fourni.

## Chiffre d'affaires par ville

Le calcul DataFrame et sa version SQL (vue temporaire `orders`) donnent les mêmes sommes pour les commandes `DELIVERED`.

| Ville | Chiffre d'affaires (MAD) |
|---|---:|
| Agadir | 1 744 833,79 |
| Casablanca | 1 721 761,53 |
| Fes | 1 722 413,71 |
| Marrakech | 1 692 246,49 |
| Rabat | 1 708 352,25 |
| Tanger | 1 693 779,19 |

### CA par catégorie et par ville

Ces montants utilisent le référentiel synthétique; ils illustrent la jointure des commandes livrées sur `restaurant_id`.

| Ville | Catégorie | CA (MAD) | Commandes livrées |
|---|---|---:|---:|
| Agadir | Asiatique | 360 216,91 | 1 341 |
| Agadir | Fast-food | 339 469,03 | 1 314 |
| Agadir | Grillades | 357 242,15 | 1 359 |
| Agadir | Italienne | 333 459,29 | 1 266 |
| Agadir | Marocaine | 354 446,41 | 1 359 |
| Casablanca | Asiatique | 376 451,51 | 1 393 |
| Casablanca | Fast-food | 347 028,86 | 1 323 |
| Casablanca | Grillades | 337 732,14 | 1 264 |
| Casablanca | Italienne | 329 000,78 | 1 240 |
| Casablanca | Marocaine | 331 548,24 | 1 272 |
| Fes | Asiatique | 350 128,44 | 1 326 |
| Fes | Fast-food | 362 666,94 | 1 351 |
| Fes | Grillades | 330 265,57 | 1 266 |
| Fes | Italienne | 354 022,20 | 1 324 |
| Fes | Marocaine | 325 330,56 | 1 263 |
| Marrakech | Asiatique | 337 242,74 | 1 274 |
| Marrakech | Fast-food | 346 412,28 | 1 321 |
| Marrakech | Grillades | 324 509,66 | 1 251 |
| Marrakech | Italienne | 358 581,34 | 1 338 |
| Marrakech | Marocaine | 325 500,47 | 1 266 |
| Rabat | Asiatique | 333 691,80 | 1 256 |
| Rabat | Fast-food | 338 755,52 | 1 289 |
| Rabat | Grillades | 339 662,37 | 1 317 |
| Rabat | Italienne | 361 252,86 | 1 368 |
| Rabat | Marocaine | 334 989,70 | 1 285 |
| Tanger | Asiatique | 340 274,89 | 1 307 |
| Tanger | Fast-food | 344 378,31 | 1 290 |
| Tanger | Grillades | 339 367,43 | 1 293 |
| Tanger | Italienne | 332 700,03 | 1 245 |
| Tanger | Marocaine | 337 058,53 | 1 284 |

## Jointure : `explain(True)`

Le notebook conserve la sortie complète de `explain(True)` dans la cellule `p3-explain`; les vues des plans logique et physique sont dans `captures/partie3-explain-logical-plan.png` et `captures/partie3-explain-physical-plan.png`.

La capture `captures/partie3-spark-ui-dag-expanded.png` montre le DAG développé du job DataFrame, avec son stage complété dans Spark UI.

- **Plan logique analysé** : jointure interne sur `restaurant_id`, après le filtre `status = DELIVERED`.
- **Plan logique optimisé par Catalyst** : ajout de filtres `isnotnull` sur les colonnes utiles et conservation du filtre de statut avant la jointure.
- **Plan physique** : `AdaptiveSparkPlan` avec `BroadcastHashJoin ..., Inner, BuildRight`. Le hint `broadcast` diffuse le petit référentiel restaurants vers les partitions des commandes, évitant un shuffle complet des deux côtés.

## UDF de distance et expression native

La règle implémentée est `court` si la distance est `< 2`, `moyen` si elle est de 2 à 5 km inclus, et `long` si elle est `> 5`. Les résultats des deux méthodes sont identiques sur les 50 000 lignes : 6 064 courtes, 10 425 moyennes et 33 511 longues.

| Variante | Temps mesuré |
|---|---:|
| UDF Python | 6,27 s |
| `when` / `otherwise` natifs | 3,42 s |

Une expression native reste visible et optimisable par Catalyst et peut profiter de la génération de code Tungsten. Une UDF Python est opaque pour Catalyst et implique un passage entre JVM et Python avec sérialisation; elle peut donc coûter davantage. Ces durées sont indicatives et non un benchmark contrôlé.

## Écriture Parquet et formats Spark

Le jeu enrichi conserve tous les statuts, comporte 50 000 lignes après relecture et est partitionné par les six valeurs de `city`. Il est écrit localement dans le volume partagé puis copié dans MinIO sous `lake/silver/orders_history/`. `captures/partie3-minio-parquet.png` montre le chemin et les partitions; `captures/partie3-minio-parquet-files.png` montre les fichiers Parquet d'une partition. La sortie de `mc ls --recursive local/lake/` est conservée dans [partie3-mc-ls-lake.png](../captures/partie3-mc-ls-lake.png).

| API | Typage et optimisation |
|---|---|
| RDD | API bas niveau; structure et opérations de haut niveau moins visibles pour l'optimiseur. Temps Partie 2 : CA par ville 6,77 s, panier moyen 1,83 s, top 5 1,63 s. |
| DataFrame | API structurée avec schéma; Catalyst optimise le plan logique, Tungsten améliore l'exécution mémoire et le code généré. Temps mesurés Partie 3 : CA par ville 12,69 s. |
| SQL | Même moteur structuré via une vue temporaire; CA par ville mesuré en 4,43 s. |
| Dataset | API structurée avec typage fort disponible en Scala/Java. PySpark ne fournit pas l'API `Dataset[T]` typée; une comparaison de son temps n'est donc pas disponible dans ce TP Python. |

Les temps RDD, DataFrame et SQL ont été pris lors d'exécutions différentes; démarrage du contexte, ressources disponibles, cache et ordre des actions influencent les mesures. Le temps DataFrame de cette exécution n'est pas inférieur au temps RDD; le résultat SQL, lancé ensuite dans le même contexte, est plus rapide. Il ne faut pas en déduire un classement général des API à partir d'un seul essai.
