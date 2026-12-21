# E-Commerce Intelligence — Analyse massive des avis clients Amazon

**Projet Big Data avec PySpark**

- Université : Akli Mohand Oulhadj de Bouira
- Niveau : Master 2 ISIL
- Groupe : 1
- Sujet : Amazon Reviews Analytics
- Catégorie : Appliances
- Année universitaire : 2026–2027

---

## 1. Résumé exécutif

Ce projet vise à analyser la satisfaction des clients Amazon à partir du dataset Amazon Reviews 2023, en utilisant Apache Spark et PySpark.

L'étude porte sur la catégorie Appliances et comprend initialement 2 128 605 avis clients.

Après suppression de 22 656 doublons exacts, 2 105 949 avis ont été conservés.

Les résultats montrent une note moyenne globale de 4,22/5, avec 79,63 % d'avis positifs et 15,48 % d'avis négatifs.

En 2023, la note moyenne atteint 3,99/5, ce qui motive une analyse approfondie des évolutions de la satisfaction.

Les analyses temporelles, les fonctions Window et les votes utiles permettent de compléter les indicateurs classiques de satisfaction.

Les expérimentations réalisées permettent également d'étudier les performances de Spark selon les formats de stockage et les configurations utilisées.

Les données disponibles couvrent la période allant jusqu'au 12 septembre 2023. L'année 2023 est donc incomplète.

## 2. Description des données

| Élément | Valeur |
|---|---|
| Source | Amazon Reviews 2023 |
| URL | https://amazon-reviews-2023.github.io/ |
| Date de téléchargement | À compléter |
| Catégorie | Appliances |
| Période couverte | 23/10/2000 – 12/09/2023 |
| Fichier des avis | Appliances.jsonl |
| Fichier des métadonnées | meta_Appliances.jsonl |
| Format source | JSONL |
| Taille des avis | 886,39 Mio |
| Taille des métadonnées | 272,08 Mio |
| Taille totale | 1 158,47 Mio |
| Nombre d'avis avant nettoyage | 2 128 605 |
| Nombre d'avis après nettoyage | 2 105 949 |
| Nombre de métadonnées | 94 327 |
| Clé de jointure | parent_asin |

### 2.1. Principales colonnes des avis

| Colonne | Description |
|---|---|
| asin | Identifiant du produit |
| parent_asin | Identifiant du produit parent |
| user_id | Identifiant de l'utilisateur |
| rating | Note attribuée au produit |
| title | Titre de l'avis |
| text | Contenu textuel de l'avis |
| timestamp | Date de publication en millisecondes |
| helpful_vote | Nombre de votes utiles |
| verified_purchase | Indicateur d'achat vérifié |
| images | Images associées à l'avis |

### 2.2. Principales colonnes des métadonnées

| Colonne | Description |
|---|---|
| parent_asin | Identifiant du produit parent |
| title | Nom du produit |
| main_category | Catégorie principale |
| categories | Liste des catégories |
| average_rating | Note moyenne du produit |
| rating_number | Nombre d'évaluations |
| price | Prix du produit |
| store | Boutique associée |
| description | Description du produit |
| details | Caractéristiques détaillées |

### 2.3. Question centrale

Quels produits et catégories présentent une satisfaction élevée ou en baisse, et quels signaux permettent de caractériser ces évolutions ?

L'objectif est de répondre à cette question en combinant plusieurs indicateurs : la note moyenne, le volume d'avis, la proportion d'avis négatifs, les évolutions temporelles et les votes utiles.

---

## 3. Task 1 — Chargement, exploration et qualité des données

### 3.1. Objectif

Cette étape consiste à charger les fichiers JSONL avec PySpark, examiner leur structure et contrôler la qualité des données avant de réaliser les analyses.

### 3.2. Contrôle de qualité

| Contrôle | Résultat |
|---|---:|
| Lignes avant nettoyage | 2 128 605 |
| Lignes après nettoyage | 2 105 949 |
| Doublons exacts détectés et supprimés | 22 656 |
| Note minimale | 1 |
| Note maximale | 5 |
| Notes invalides | 0 |
| Votes utiles négatifs | 0 |
| Avis incomplets détectés | 2 022 |
| Métadonnées produits | 94 327 |
| Doublons de clés dans les métadonnées | 0 |

### 3.3. Transformations réalisées

- Chargement des fichiers JSONL dans des DataFrames Spark.
- Inspection des schémas et des champs imbriqués.
- Vérification des valeurs nulles.
- Contrôle des notes et des votes utiles.
- Suppression des doublons exacts avec `dropDuplicates()`.
- Conversion du timestamp en date exploitable.
- Extraction de l'année de publication.

### 3.4. Interprétation

La suppression des doublons permet de limiter la surreprésentation artificielle de certains avis.

Les notes respectent l'intervalle attendu de 1 à 5. Aucun nombre négatif de votes utiles n'a été détecté.

Les avis incomplets ont été identifiés, mais conservés lorsqu'ils contiennent des informations numériques exploitables.

---

## 4. Task 2 — Filtrage et exploration avancée

### 4.1. Objectif

Identifier des sous-ensembles pertinents afin d'étudier les comportements des clients et les caractéristiques des avis.

### 4.2. Résultats des filtrages

| Filtrage | Nombre d'avis | Note moyenne |
|---|---:|---:|
| Ensemble des avis nettoyés | 2 105 949 | 4,22 |
| Avis négatifs : note ≤ 2 | 325 950 | — |
| Avis publiés en 2023 | 123 247 | 3,99 |
| Avis avec au moins 5 votes utiles | 73 034 | 3,58 |
| Avis issus d'achats vérifiés | 2 018 404 | 4,25 |
| Avis incomplets | 2 022 | — |

Les avis ayant reçu au moins cinq votes utiles présentent une moyenne de 19,66 votes utiles.

### 4.3. Produits ayant les volumes d'avis les plus élevés

| Identifiant du produit | Nombre d'avis | Note moyenne |
|---|---:|---:|
| B0B3DB5HTC | 11 906 | 4,86 |
| B07RNJY499 | 11 483 | 4,16 |
| B07WTXWC32 | 8 420 | 4,50 |
| B08YBGCNHP | 7 257 | 4,33 |
| B000AST3AK | 6 978 | 4,34 |
| B01KJ2FVFW | 6 081 | 4,85 |
| B00UXG4WR8 | 5 831 | 4,08 |
| B000DLB2FI | 5 675 | 3,79 |
| B081KSD3BK | 5 626 | 4,08 |
| B09YC8YCV6 | 5 357 | 3,69 |

### 4.4. Interprétation

Un volume important d'avis ne garantit pas une satisfaction élevée.

Certains produits très évalués présentent des notes relativement faibles. Le nombre d'avis doit donc être étudié conjointement avec la note moyenne et le taux d'avis négatifs.

---

## 5. Task 3 — Agrégations multidimensionnelles

### 5.1. Distribution des notes

| Note | Nombre d'avis | Pourcentage |
|---|---:|---:|
| 1 étoile | 247 203 | 11,74 % |
| 2 étoiles | 78 747 | 3,74 % |
| 3 étoiles | 102 963 | 4,89 % |
| 4 étoiles | 206 102 | 9,79 % |
| 5 étoiles | 1 470 934 | 69,85 % |
| Total | 2 105 949 | 100 % |

Les pourcentages sont calculés sur l'ensemble des avis nettoyés. De faibles écarts de total peuvent apparaître en raison des arrondis.

### 5.2. Indicateurs statistiques

| Indicateur | Valeur |
|---|---:|
| Note moyenne | 4,22 |
| Premier quartile Q1 | 4 |
| Médiane | 5 |
| Troisième quartile Q3 | 5 |
| Taux d'avis négatifs | 15,48 % |
| Taux d'avis neutres | 4,89 % |
| Taux d'avis positifs | 79,63 % |

Définition des indicateurs :

- Avis négatifs : notes de 1 ou 2.
- Avis neutres : note de 3.
- Avis positifs : notes de 4 ou 5.

### 5.3. Classification des produits

| Niveau de satisfaction | Nombre de produits | Moyenne des notes par produit |
|---|---:|---:|
| Excellent : moyenne ≥ 4 | 65 122 | 4,71 |
| Moyen : moyenne entre 3 et 4, hors 4 | 15 640 | 3,40 |
| Faible : moyenne < 3 | 13 557 | 1,61 |
| Total | 94 319 | — |

### 5.4. Interprétation

La distribution des notes est fortement orientée vers les évaluations positives.

Cependant, la présence de 325 950 avis négatifs montre que la note moyenne globale ne suffit pas pour caractériser l'ensemble des expériences clients.

La classification des produits permet d'identifier les produits nécessitant une analyse complémentaire.

---

## 6. Task 4 — Jointures et enrichissement

### 6.1. Objectif

Enrichir les avis clients avec les informations descriptives des produits.

### 6.2. Clé et type de jointure

La clé utilisée est `parent_asin`.

Une jointure de type `LEFT JOIN` permet de conserver tous les avis, même lorsqu'aucune métadonnée correspondante n'est disponible.

### 6.3. Résultats

| Indicateur | Résultat |
|---|---:|
| Avis en entrée | 2 105 949 |
| Métadonnées en entrée | 94 327 |
| Lignes après jointure | 2 105 949 |
| Colonnes après jointure | 27 |
| Avis sans métadonnées correspondantes | 0 |
| Doublons de clés dans les métadonnées | 0 |
| Produits distincts ayant des avis | 94 319 |
| Produits sans avis | 8 |

### 6.4. Cardinalité et interprétation

La relation entre les avis et les métadonnées est de type plusieurs-à-un.

Plusieurs avis peuvent correspondre au même produit, tandis que chaque clé `parent_asin` est unique dans les métadonnées.

Le nombre de lignes reste stable après la jointure, ce qui indique que celle-ci n'a pas multiplié artificiellement les observations.

---

## 7. Task 5 — Analyses avec Spark SQL

### 7.1. Objectif

Utiliser Spark SQL pour réaliser des analyses de réputation et comparer les résultats avec l'API DataFrame.

Les requêtes suivantes présentent la logique des trois analyses réalisées sur la vue temporaire `reviews_sql`. Les cellules originales et leurs résultats sont disponibles dans le notebook.

### 7.2. Requête 1 — Produits les mieux évalués

Un seuil minimal de 100 avis est appliqué pour limiter l'influence des produits ayant très peu d'évaluations.

```sql
SELECT
    product_id,
    COUNT(*) AS nombre_avis,
    ROUND(AVG(rating), 2) AS note_moyenne,
    ROUND(
        100.0 * SUM(
            CASE WHEN rating <= 2 THEN 1 ELSE 0 END
        ) / COUNT(*), 2
    ) AS taux_negatif
FROM reviews_sql
GROUP BY product_id
HAVING COUNT(*) >= 100
ORDER BY note_moyenne DESC
LIMIT 10;
```

#### Principaux résultats observés

| Produit | Nombre d'avis | Note moyenne | Avis négatifs |
|---|---:|---:|---:|
| B00LQDJCU4 | 108 | 4,96 | 0,00 % |
| B07K91D1PB | 151 | 4,95 | 0,00 % |
| B07KPMB4NG | 231 | 4,93 | 0,87 % |
| B096KBX293 | 125 | 4,93 | 0,80 % |
| B08NB5VNC6 | 210 | 4,92 | 1,90 % |

### 7.3. Requête 2 — Produits les plus évalués

```sql
SELECT
    product_id,
    COUNT(*) AS nombre_avis,
    ROUND(AVG(rating), 2) AS note_moyenne,
    ROUND(
        100.0 * SUM(
            CASE WHEN rating <= 2 THEN 1 ELSE 0 END
        ) / COUNT(*), 2
    ) AS taux_negatif
FROM reviews_sql
GROUP BY product_id
ORDER BY nombre_avis DESC
LIMIT 10;
```

#### Principaux résultats

| Produit | Nombre d'avis | Note moyenne | Avis négatifs |
|---|---:|---:|---:|
| B0B3DB5HTC | 11 906 | 4,86 | 1,75 % |
| B07RNJY499 | 11 483 | 4,16 | 17,01 % |
| B07WTXWC32 | 8 420 | 4,50 | 8,81 % |
| B08YBGCNHP | 7 257 | 4,33 | 12,99 % |
| B000AST3AK | 6 978 | 4,34 | 11,71 % |

### 7.4. Requête 3 — Évolution mensuelle de la satisfaction

```sql
SELECT
    DATE_FORMAT(review_date, 'yyyy-MM') AS month,
    COUNT(*) AS total_reviews,
    ROUND(AVG(rating), 2) AS average_rating,
    ROUND(
        100.0 * SUM(
            CASE WHEN rating <= 2 THEN 1 ELSE 0 END
        ) / COUNT(*), 2
    ) AS negative_reviews_percentage
FROM reviews_sql
GROUP BY DATE_FORMAT(review_date, 'yyyy-MM')
HAVING COUNT(*) >= 100
ORDER BY month;
```

Cette requête permet de suivre simultanément le volume mensuel, la note moyenne et la proportion d'avis négatifs.

### 7.5. Comparaison entre Spark SQL et DataFrame API

La première analyse a également été réalisée avec l'API DataFrame.

Les résultats ont été comparés en utilisant `exceptAll()` dans les deux directions.

Résultat obtenu :

**SUCCESS : Les résultats SQL et DataFrame sont identiques.**

Cette vérification confirme l'équivalence des résultats pour la requête comparée.

### 7.6. Interprétation

Spark SQL facilite l'expression des requêtes analytiques, tandis que l'API DataFrame offre une approche programmatique adaptée aux pipelines de traitement.

Les deux interfaces exploitent les mécanismes d'optimisation de Spark.

---

## 8. Task 6 — Analyse temporelle et visualisations

### 8.1. Méthodologie

Les avis sont regroupés par mois à partir de la colonne `review_date`.

Trois indicateurs sont calculés :

- Le nombre mensuel d'avis.
- La note moyenne mensuelle.
- Le pourcentage mensuel d'avis négatifs.

Un seuil minimal de 100 avis par mois est utilisé.

Au total, 175 mois sont retenus, entre janvier 2009 et septembre 2023.

### 8.2. Graphique 1 — Volume mensuel des avis

![Volume mensuel des avis](output/figures/graphique_1_volume_mensuel.png)

Ce graphique permet d'observer les variations du volume d'avis et d'identifier les périodes de forte ou de faible activité.

### 8.3. Graphique 2 — Évolution de la note moyenne

![Évolution de la note moyenne](output/figures/graphique_2_note_moyenne.png)

L'évolution de la note moyenne permet de repérer les périodes pendant lesquelles la satisfaction des clients diminue.

### 8.4. Graphique 3 — Évolution du taux d'avis négatifs

![Évolution du taux d'avis négatifs](output/figures/graphique_3_avis_negatifs.png)

Cet indicateur complète la note moyenne en mettant en évidence les expériences clients défavorables.

### 8.5. Périodes présentant des taux négatifs élevés

| Mois | Nombre d'avis | Note moyenne | Avis négatifs |
|---|---:|---:|---:|
| Décembre 2009 | 190 | 3,65 | 27,37 % |
| Juin 2023 | 6 050 | 3,78 | 27,11 % |
| Mai 2023 | 9 569 | 3,83 | 25,72 % |
| Juillet 2023 | 4 801 | 3,84 | 25,49 % |

### 8.6. Interprétation

Plusieurs mois de 2023 présentent des taux d'avis négatifs élevés.

La note moyenne et le taux d'avis négatifs apportent des informations complémentaires sur la satisfaction.

Le mois de septembre 2023 est incomplet, car les données s'arrêtent au 12 septembre.

---

## 9. Task 7 — Window Functions et classements avancés

### 9.1. Objectif

Analyser les performances relatives des produits et leurs évolutions temporelles sans perdre les informations individuelles des groupes.

### 9.2. Fonctions utilisées

| Analyse | Fonction | Résultat |
|---|---|---|
| Classement par catégorie | `dense_rank()` | Classement des produits selon leur réputation |
| Comparaison temporelle | `lag()` | Note de la période précédente |
| Moyenne mobile | `avg()` avec `rowsBetween()` | Lissage des variations |

### 9.3. Classement des produits

Une fenêtre partitionnée par catégorie permet de classer les produits selon leur note moyenne.

La fonction `dense_rank()` attribue le même rang aux produits ayant des valeurs identiques, sans créer de saut dans les rangs suivants.

### 9.4. Comparaison entre périodes

La fonction `lag()` permet de récupérer la note moyenne de la période précédente disponible pour chaque produit.

L'évolution est calculée par :

Évolution = Note actuelle − Note précédente

Une valeur négative indique une diminution de la satisfaction.

### 9.5. Moyenne mobile

Une fenêtre définie avec `rowsBetween(-2, 0)` permet de calculer la moyenne de la période actuelle et des deux observations précédentes disponibles.

Cette moyenne mobile ne correspond pas nécessairement à trois années calendaires consécutives lorsque certaines années sont absentes.

### 9.6. Interprétation

Les fonctions Window permettent de détecter des évolutions qui ne sont pas visibles dans une simple agrégation globale.

Elles facilitent notamment l'identification des produits dont la réputation se dégrade.

---

## 10. Task 8 — Expérimentation et comparaison des performances

### 10.1. Environnement expérimental

| Élément | Configuration |
|---|---|
| Système d'exploitation | Windows 10 |
| Environnement Linux | Ubuntu sous WSL2 |
| Processeurs logiques disponibles dans WSL | 4 |
| Mémoire disponible dans WSL | Environ 4,8 Gio |
| Swap | 8 Gio |
| Python | 3.14.4 |
| Java | 17 |
| Apache Spark | 3.5.8 |
| PySpark | 3.5.8 |
| Mode d'exécution principal | local[*] |
| Shuffle partitions | 8 |
| Formats étudiés | JSONL et Parquet |

### 10.2. Comparaison JSONL et Parquet

| Format | Nombre de lignes | Temps mesuré |
|---|---:|---:|
| JSONL initial | 2 128 605 | 33,30 s |
| Parquet nettoyé | 2 105 949 | 3,13 s |

Le temps d'écriture du fichier Parquet est de 103 secondes.

Le rapport entre les temps mesurés est d'environ 10,64.

Cependant, les deux fichiers ne contiennent pas exactement le même nombre de lignes. Cette comparaison constitue donc une observation expérimentale et non une mesure parfaitement contrôlée de l'accélération liée au seul format.

### 10.3. Partitionnement des données

Le partitionnement par année permet d'organiser physiquement les données selon leur période.

| Indicateur | Résultat |
|---|---:|
| Temps d'écriture partitionnée | 150,70 s |
| Nombre de dossiers créés | 25 |
| Lecture de toutes les partitions | 8,51 s |
| Lecture de la partition 2023 | 4,94 s |
| Nombre d'avis en 2023 | 123 247 |

La lecture ciblée d'une partition peut limiter le volume de données consulté.

Les temps de lecture globale et ciblée ne sont toutefois pas directement comparables, car les volumes traités sont différents.

### 10.4. Comparaison avec et sans cache

L'expérience a été réalisée sur un échantillon de données.

| Configuration | Run 1 (s) | Run 2 (s) | Run 3 (s) | Moyenne (s) |
|---|---:|---:|---:|---:|
| Sans cache | 0,17 | 0,19 | 0,19 | 0,18 |
| Avec cache | 20,57 | 0,37 | 0,56 | 7,17 |

Après la première exécution, le temps moyen des deux lectures suivantes avec cache est d'environ 0,46 seconde.

La première exécution avec cache présente un coût important lié à la matérialisation des données.

Dans cette expérience, le cache n'a pas démontré de gain sur la moyenne des trois exécutions par rapport à l'exécution sans cache. Les résultats peuvent être influencés par les optimisations de Spark, le cache du système et la nature de l'opération mesurée.

**Limite de l'expérience :** la mise en cache de l'ensemble du DataFrame a provoqué une erreur `OutOfMemoryError: Java heap space`. Cette situation montre que la mise en cache de données volumineuses peut dépasser les ressources mémoire disponibles dans l'environnement local.

### 10.5. Schéma automatique et schéma explicite

| Configuration | Nombre de lignes | Temps mesuré |
|---|---:|---:|
| Schéma automatique | 2 128 605 | 31,12 s |
| Schéma explicite | 2 128 605 | 9,96 s |

Les deux configurations traitent exactement le même nombre de lignes.

L'utilisation du schéma explicite présente un facteur d'accélération d'environ 3,12, correspondant à une réduction du temps mesuré d'environ 68 %.

Cette amélioration s'explique notamment par l'absence d'une étape complète d'inférence automatique du schéma.

**Conclusion :** l'utilisation d'un schéma explicite améliore les performances de lecture et permet de mieux contrôler les types des colonnes.

### 10.6. Analyse du plan d'exécution

La méthode `explain("formatted")` permet d'examiner le plan physique généré par Spark.

Les principales opérations observées sont :

- `Scan parquet` : lecture des colonnes nécessaires depuis les fichiers Parquet.
- `Filter` : application du filtre sur les notes supérieures ou égales à 4.
- `Project` : extraction de l'année à partir de la date de l'avis.
- `HashAggregate` : calcul des agrégations.
- `Exchange` : redistribution des données selon l'année.
- `AdaptiveSparkPlan` : utilisation du plan d'exécution adaptatif.

Le plan montre également les filtres poussés vers la lecture Parquet (`PushedFilters`), ce qui permet de limiter les données à traiter.

**Conclusion :** cette analyse permet de comprendre les opérations physiques réalisées par Spark et d'observer le rôle de son optimiseur dans le traitement des données.

### 10.7. Captures Spark UI

#### Jobs

![Spark Jobs](output/screenshots/spark_jobs.png)

Cette interface présente les différents jobs exécutés par Spark.

#### Stages

![Spark Stages](output/screenshots/spark_stages.png)

Cette interface permet d'observer les étapes d'exécution et les tâches associées.

#### Storage

![Spark Storage](output/screenshots/spark_storage.png)

Cette interface permet d'examiner les informations relatives aux données mises en cache.

### 10.8. Conclusion de performance

Les expérimentations montrent l'intérêt potentiel du format Parquet et de la définition explicite du schéma pour certains traitements.

Le partitionnement peut également être intéressant lorsque les requêtes ciblent régulièrement certaines périodes.

Les résultats dépendent néanmoins du matériel, des ressources disponibles, des opérations mesurées et de l'état du système.

Les gains de performance doivent être interprétés en tenant compte des limites expérimentales.

---

## 11. Task 9 — Customer Satisfaction Intelligence

### 11.1. Objectif

Identifier les produits présentant une diminution de la satisfaction et étudier les signaux complémentaires associés à leur réputation.

### 11.2. Méthodologie

Les indicateurs suivants sont calculés par produit et par année :

- Nombre d'avis.
- Note moyenne.
- Pourcentage d'avis négatifs.
- Variation de la note moyenne.
- Nombre moyen de votes utiles.

Les produits étudiés pour 2023 disposent d'au moins 20 avis et d'une note pour une période précédente.

### 11.3. Produits présentant les diminutions les plus importantes

| Produit | Avis en 2023 | Note précédente | Note 2023 | Variation | Avis négatifs |
|---|---:|---:|---:|---:|---:|
| B0C269CC8F | 21 | 4,07 | 1,95 | -2,12 | 76,19 % |
| B0B5RMX4HM | 34 | 3,86 | 1,76 | -2,10 | 76,47 % |
| B07WMTZCBF | 25 | 5,00 | 3,12 | -1,88 | 40,00 % |
| B099PQS1C5 | 38 | 3,14 | 1,26 | -1,88 | 94,74 % |
| B0BB2R22PJ | 20 | 3,45 | 1,75 | -1,70 | 80,00 % |
| B08WJ2F8LL | 23 | 4,40 | 2,87 | -1,53 | 52,17 % |
| B0B5ZS1M3P | 20 | 3,86 | 2,35 | -1,51 | 65,00 % |
| B01FF4ASTS | 107 | 3,55 | 2,05 | -1,50 | 70,09 % |
| B09SHCVKBZ | 28 | 4,53 | 3,04 | -1,49 | 42,86 % |
| B0BCRFWRW8 | 21 | 5,00 | 3,52 | -1,48 | 33,33 % |

### 11.4. Analyse des résultats

Le produit B0C269CC8F présente la diminution la plus importante parmi les résultats affichés, avec une variation de -2,12 points.

Le produit B099PQS1C5 présente un taux d'avis négatifs particulièrement élevé de 94,74 %.

Le produit B01FF4ASTS présente également une baisse importante, fondée sur un volume de 107 avis en 2023.

Ces produits constituent des signaux d'alerte nécessitant une analyse complémentaire.

Une baisse entre deux observations ne permet toutefois pas de démontrer une dégradation persistante sur plusieurs périodes consécutives. De plus, la période 2023 est incomplète.

### 11.5. Analyse des votes utiles

Les avis ayant reçu au moins cinq votes utiles représentent 73 034 observations.

Leur note moyenne est de 3,58/5, contre 4,22/5 pour l'ensemble des avis nettoyés.

Le nombre moyen de votes utiles dans ce sous-ensemble est de 19,66.

Une analyse complémentaire a également été réalisée sur les produits identifiés comme étant en baisse, en comparant les années 2022 et 2023.

Par exemple, le produit B003BNZ954 voit sa note moyenne passer de 3,30 en 2022 à 2,38 en 2023. Son nombre d'avis négatifs reste égal à 20, malgré la diminution du nombre total d'avis de 47 à 32.

Les votes utiles apportent un indicateur complémentaire sur les avis jugés pertinents par les autres utilisateurs. Ils ne constituent cependant pas une mesure directe de la qualité du produit.

**Limite :** l'analyse des votes utiles réalisée sur les produits en baisse ne constitue pas un classement global de tous les produits selon leur nombre total de votes utiles. Cette dernière analyse reste une perspective d'amélioration.

### 11.6. Réponses aux questions métier

**Question 1 : Un produit avec peu d'avis et une note parfaite est-il comparable à un produit très évalué ?**

Non. Une note parfaite fondée sur un faible nombre d'avis est généralement moins stable. Le volume d'observations doit accompagner la note moyenne.

**Question 2 : Quels produits connaissent une baisse persistante de leur note ?**

Les produits B0C269CC8F, B0B5RMX4HM et B099PQS1C5 présentent des diminutions importantes dans la comparaison réalisée. Une analyse sur plusieurs périodes consécutives est nécessaire pour confirmer leur caractère persistant.

**Question 3 : La part d'avis négatifs évolue-t-elle de la même manière que la note moyenne ?**

Ces deux indicateurs sont complémentaires. Une augmentation de la proportion d'avis négatifs peut accompagner une diminution de la note moyenne. Leur évolution n'est toutefois pas systématiquement identique.

**Question 4 : Quels produits reçoivent beaucoup de votes utiles ?**

L'analyse identifie 73 034 avis ayant reçu au moins cinq votes utiles. Des agrégations par produit et par année ont également été réalisées sur les produits en baisse. Un classement global des produits par nombre total de votes utiles reste à compléter pour répondre précisément à cette question.

**Question 5 : Les avis Amazon représentent-ils tous les clients ?**

Non. Les avis sont auto-sélectionnés. Tous les acheteurs ne publient pas d'évaluation et certaines expériences particulièrement positives ou négatives peuvent être surreprésentées.

---

## 12. Limites et menaces à la validité

### 12.1. Couverture des données

L'analyse concerne uniquement la catégorie Appliances. Les résultats ne peuvent pas être généralisés automatiquement à l'ensemble des produits Amazon.

### 12.2. Qualité des données

Certaines informations descriptives sont manquantes. Des avis incomplets ont également été identifiés.

### 12.3. Biais de sélection

Les clients qui publient des avis ne représentent pas nécessairement l'ensemble des acheteurs.

### 12.4. Choix des seuils

Les seuils de 100 avis pour certaines analyses de réputation et de 20 avis pour l'analyse des produits en baisse influencent les résultats.

### 12.5. Limites temporelles

Les données s'arrêtent au 12 septembre 2023. L'année 2023 est donc incomplète.

La comparaison de deux périodes ne permet pas à elle seule d'établir une tendance persistante.

### 12.6. Limites des indicateurs

La note moyenne peut masquer des distributions différentes.

Les votes utiles reflètent l'utilité perçue des avis et ne constituent pas une mesure directe de la qualité des produits.

### 12.7. Limites techniques

Les expérimentations sont réalisées dans un environnement Spark local sous WSL2.

Les résultats de performance ne peuvent pas être généralisés directement à un cluster distribué.

Certaines comparaisons utilisent des volumes de données différents ou peuvent être influencées par les caches et les optimisations du système.

---


## 13. Contributions individuelles

| Membre | Nom | Contributions |
|---|---|---|
| 1 | Kennai Imene | Préparation et nettoyage des données, traitement avec PySpark, analyses statistiques, analyses de satisfaction et rédaction du rapport. |
| 2 | Achour Wafa | Participation à l'exploration des données, aux agrégations et à l'interprétation des résultats. |
| 3 | Merzouk Siham | Participation aux analyses SQL, aux fonctions Window et aux visualisations temporelles. |
| 4 | Kerrouche Dina | Participation aux expérimentations de performance, à l'analyse des résultats et à la documentation du projet. |

## 14. Conclusion générale

Ce projet a permis de mettre en pratique les principales fonctionnalités d'Apache Spark et de PySpark pour le traitement et l'analyse de données volumineuses.

L'analyse de la catégorie Appliances repose sur 2 105 949 avis nettoyés.

Trois résultats principaux ressortent de cette étude :

1. La satisfaction globale est élevée, avec une note moyenne de 4,22/5 et 79,63 % d'avis positifs.
2. Plusieurs produits présentent des diminutions importantes de leur note et des proportions élevées d'avis négatifs.
3. Les expérimentations montrent notamment l'intérêt du schéma explicite et du format Parquet pour optimiser certains traitements, sous réserve des limites expérimentales identifiées.

La combinaison de plusieurs indicateurs permet d'obtenir une vision plus complète de la satisfaction des clients.

Comme perspectives d'amélioration, il serait pertinent d'étudier les baisses sur plusieurs périodes consécutives, de réaliser un classement global des produits selon leurs votes utiles et de compléter l'analyse par une approche NLP appliquée au contenu textuel des avis.

---

## 15. Checklist avant remise

- [ ] Le notebook s'exécute intégralement de haut en bas sans erreur.
- [x] Les neuf tâches sont traitées dans le notebook.
- [ ] Les résultats du rapport correspondent aux sorties finales du notebook.
- [x] Les trois graphiques sont présents dans `output/figures/`.
- [x] Les captures Spark UI sont présentes dans `output/screenshots/`.
- [x] Le notebook porte le numéro du Groupe 1.
- [x] Le fichier README.md est préparé.
- [ ] La date de téléchargement est renseignée.
- [ ] Les données brutes et les fichiers volumineux sont exclus du dépôt final.
- [ ] Les contributions individuelles sont renseignées.
- [ ] Les commits et Pull Requests sont vérifiés.
- [ ] Le projet est publié sur GitHub.
- [ ] Chaque membre sait expliquer le pipeline.

---

## Références

- Amazon Reviews 2023 : https://amazon-reviews-2023.github.io/
- Documentation Apache Spark : https://spark.apache.org/docs/3.5.8/
- Documentation PySpark : https://spark.apache.org/docs/3.5.8/api/python/
- Documentation JupyterLab : https://jupyterlab.readthedocs.io/
- Documentation Git : https://git-scm.com/doc

---

**Fin du rapport — Amazon Reviews Analytics — Groupe 1**