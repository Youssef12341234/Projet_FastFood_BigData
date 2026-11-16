# Partie 4 — Analyse de graphes avec GraphFrames

## Données et graphe

Le notebook lit `lake/silver/orders_history/` et garde les 39 045 commandes `DELIVERED`. La construction utilise le référentiel synthétique de la Partie 3; les catégories ne sont donc pas celles du référentiel officiel du cours. Comme ce référentiel ne contient pas la ville des restaurants, l'attribut `city` d'un sommet restaurant est la ville la plus fréquente dans ses commandes livrées.

Le graphe orienté contient **9 999 sommets** (9 799 clients et 200 restaurants) et **38 674 arêtes**. Les sommets ont les colonnes `id`, `type`, `city`, `category`; les arêtes client→restaurant sont agrégées par couple et contiennent `order_count` et `amount_mad`. Les degrés comptent ainsi les voisins distincts, pas le nombre de commandes.

Le notebook utilise le binding Python `graphframes==0.6.0` et le paquet JVM demandé `graphframes:graphframes:0.8.3-spark3.5-s_2.12`.

## Degrés

### Top 10 des restaurants par nombre de clients distincts (`inDegree`)

| Rang | Restaurant | Clients distincts |
|---:|---|---:|
| 1 | R-137 | 226 |
| 2 | R-119 | 224 |
| 3 | R-098 | 221 |
| 4 | R-114 | 221 |
| 5 | R-186 | 220 |
| 6 | R-123 | 218 |
| 7 | R-134 | 218 |
| 8 | R-027 | 217 |
| 9 | R-085 | 217 |
| 10 | R-164 | 216 |

### Top 10 des clients par restaurants distincts fréquentés (`outDegree`)

| Rang | Client | Restaurants distincts |
|---:|---|---:|
| 1 | C-05973 | 15 |
| 2 | C-00033 | 12 |
| 3 | C-01719 | 11 |
| 4 | C-02084 | 11 |
| 5 | C-02202 | 11 |
| 6 | C-02252 | 11 |
| 7 | C-02900 | 11 |
| 8 | C-03380 | 11 |
| 9 | C-06035 | 11 |
| 10 | C-07680 | 11 |

## PageRank et comparaison au top de la Partie 2

PageRank a été exécuté avec `resetProbability=0.15` et `maxIter=10`.

| Rang | Restaurant | PageRank |
|---:|---|---:|
| 1 | R-186 | 28,7764 |
| 2 | R-085 | 28,5405 |
| 3 | R-164 | 28,0606 |
| 4 | R-114 | 27,8055 |
| 5 | R-065 | 27,4272 |
| 6 | R-134 | 26,7683 |
| 7 | R-046 | 26,6796 |
| 8 | R-051 | 26,5870 |
| 9 | R-059 | 26,5736 |
| 10 | R-111 | 26,5044 |

Le top 5 par commandes livrées en Partie 2 était `R-137` (228), `R-119` (226), `R-114` (224), `R-186` (223) et `R-134` (222). R-114 et R-186 figurent dans les deux top 5. Les deux classements mesurent des choses différentes : le volume compte toutes les commandes, tandis que le degré entrant compte les clients distincts. PageRank évalue l'importance structurelle dans le graphe orienté et, ici, les arêtes ne sont pas pondérées par le nombre de commandes. Les écarts de classement sont donc attendus.

## Composantes connexes

Après `sc.setCheckpointDir("/opt/fastfood-data/checkpoints/graphframes-partie4")`, `connectedComponents()` a trouvé **1 composante**, de taille **9 999 sommets**. Le chemin de checkpoint est sur le volume partagé entre Jupyter et les Workers. Spark avertit qu'il s'agit d'un système de fichiers local; le calcul a réussi dans ce déploiement Compose grâce au montage partagé. Pour un cluster réel, utiliser un stockage de checkpoint distribué tel que HDFS.

## Motifs et recommandation

Le motif `"(c)-[e1]->(r1); (c)-[e2]->(r2)"`, filtré avec `r1.category = r2.category` et `r1.id < r2.id`, a trouvé **14 440 motifs**. Exemples : C-00001 a commandé dans R-109 et R-189 (Fast-food), et dans R-111 et R-186 (Marocaine); C-00003 a commandé dans R-048 et R-068 (Grillades).

Exemple de recommandation : pour C-00001, qui a des achats dans la catégorie Fast-food, proposer **R-119**. Ce restaurant est dans la même catégorie, n'est pas déjà fréquenté par ce client et a le plus grand `inDegree` parmi les candidats correspondants (224 clients distincts).

## Chiffre d'affaires avec `aggregateMessages`

Le montant total de chaque arête est envoyé au sommet destination; `aggregateMessages` a été comparé à `groupBy(dst).sum(amount_mad)` sur les mêmes arêtes. Les **200 restaurants** ont été vérifiés; l'écart maximal mesuré est `0,0000000001 MAD`.

| Rang | Restaurant | Ville dominante observée | Catégorie | CA reçu (MAD) |
|---:|---|---|---|---:|
| 1 | R-119 | Casablanca | Fast-food | 61 280,68 |
| 2 | R-027 | Rabat | Italienne | 61 044,73 |
| 3 | R-020 | Agadir | Asiatique | 60 143,56 |
| 4 | R-002 | Marrakech | Italienne | 60 131,75 |
| 5 | R-114 | Rabat | Fast-food | 59 762,50 |
| 6 | R-134 | Rabat | Fast-food | 59 125,77 |
| 7 | R-070 | Marrakech | Asiatique | 58 873,90 |
| 8 | R-085 | Casablanca | Asiatique | 58 503,84 |
| 9 | R-059 | Fes | Fast-food | 58 113,05 |
| 10 | R-100 | Fes | Asiatique | 58 108,07 |

## GraphX, GraphFrames et Pregel

**GraphX** est l'API historique de graphes de Spark, fondée sur les RDD en Scala. Son type `Graph[VD, ED]` sépare les attributs des sommets et des arêtes; les calculs peuvent s'exprimer avec Pregel. **GraphFrames** représente ces éléments par des DataFrames (`id`, `src`, `dst`) et ajoute la recherche déclarative de motifs avec `find`. Catalyst peut optimiser les plans DataFrame, et l'API est directement utilisable en PySpark; c'est pourquoi elle convient à ce TP Python.

Dans le modèle **Pregel**, les sommets reçoivent les messages de leurs voisins, mettent à jour leur état, puis émettent des messages sur leurs arêtes. Ces super-étapes se répètent jusqu'à convergence ou jusqu'à une limite d'itérations. PageRank propage et agrège les scores au fil des itérations. `aggregateMessages` fournit l'opération d'envoi et d'agrégation des messages (ici, les montants vers les restaurants); une invocation isolée effectue cette agrégation sans constituer à elle seule une boucle Pregel complète.

## Captures d'écran

- [Degrés entrants et sortants](../captures/partie4-degrees.png)
- [PageRank et comparaison avec le top de la Partie 2](../captures/partie4-pagerank.png)
- [Composantes connexes](../captures/partie4-components.png)
- [Motifs et recommandation](../captures/partie4-motifs-recommendation.png)
- [Chiffre d'affaires avec `aggregateMessages`](../captures/partie4-aggregate-messages.png)
