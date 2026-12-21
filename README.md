# Amazon Reviews Analytics — Group 1

## Membres du groupe

| N° | Nom et prénom |
|---|---|
| 1 | Kennai Imane |
| 2 | Achour Wafa |
| 3 | Kerrouche Dina |
| 4 | MerzouK Siham |

## Présentation du projet

Ce projet Big Data consiste à analyser les avis clients Amazon afin d'évaluer la satisfaction, d'étudier la réputation des produits et de détecter les évolutions négatives à l'aide d'Apache Spark et PySpark.

## Dataset

- **Source :** Amazon Reviews 2023
- **Catégorie :** Appliances
- **Fichier des avis :** `Appliances.jsonl`
- **Fichier des métadonnées :** `meta_Appliances.jsonl`
- **Nombre initial d'avis :** 2 128 605
- **Nombre de métadonnées produits :** 94 327
- **Période :** 23 octobre 2000 – 12 septembre 2023

Les fichiers de données doivent être placés dans le dossier `data/`. Ce dossier n'est pas publié sur GitHub en raison de sa taille.

## Technologies utilisées

- Python 3.14.4
- Apache Spark 3.5.8
- PySpark 3.5.8
- Spark SQL
- JupyterLab
- JSONL et Parquet
- Matplotlib et Pandas

## Structure du projet

```text
BigData_M2_Groupe01_Amazon_Reviews_Analytics/
│
├── README.md
├── Rapport_Groupe1.md
├── notebooks/
│   └── Amazon_Reviews_Group1.ipynb
│
└── output/
    ├── figures/
    │   ├── graphique_1_volume_mensuel.png
    │   ├── graphique_2_volume_mensuel.png
    │   ├── graphique_3_avis_negatifs.png
    │   ├── monthly_average_rating.png
    │   └── monthly_negative_reviews.png
    │
    └── screenshots/
        ├── spark_jobs.png
        ├── spark_stages.png
        └── spark_storage.png
```

## Travaux réalisés

1. Chargement, exploration et nettoyage des données.
2. Filtrage et exploration avancée.
3. Agrégations et indicateurs statistiques.
4. Jointure entre avis et métadonnées.
5. Analyses avec Spark SQL et comparaison avec DataFrame API.
6. Analyse temporelle et visualisations.
7. Fonctions Window et classements avancés.
8. Comparaison des performances Spark.
9. Analyse de la satisfaction client et questions métier.

## Résultats principaux

- **2 128 605** avis initialement chargés.
- **22 656** doublons exacts supprimés.
- **2 105 949** avis après nettoyage.
- **Note moyenne globale :** 4,22/5.
- **Pourcentage d'avis négatifs :** 15,48 %.
- **Pourcentage d'avis positifs :** 79,63 %.
- Le format Parquet a permis une lecture nettement plus rapide lors de l'expérimentation réalisée.

## Visualisations

### Volume mensuel des avis

![Volume mensuel](output/figures/graphique_1_volume_mensuel.png)

### Deuxième graphique

![Deuxième graphique](output/figures/graphique_2_volume_mensuel.png)

### Évolution des avis négatifs

![Avis négatifs](output/figures/graphique_3_avis_negatifs.png)

### Évolution mensuelle de la note moyenne

![Note moyenne](output/figures/monthly_average_rating.png)

### Évolution mensuelle des avis négatifs

![Avis négatifs mensuels](output/figures/monthly_negative_reviews.png)

## Captures d'écran Spark UI

- **Jobs :** `output/screenshots/spark_jobs.png`
- **Stages :** `output/screenshots/spark_stages.png`
- **Storage :** `output/screenshots/spark_storage.png`

## Exécution

Ouvrir le notebook suivant dans JupyterLab :

`notebooks/Amazon_Reviews_Group1.ipynb`

Les fichiers de données doivent être présents dans le dossier `data/` pour exécuter les cellules du notebook.

## Limites

- Les analyses portent uniquement sur la catégorie Appliances.
- Les données s'arrêtent au 12 septembre 2023 ; l'année 2023 est donc incomplète.
- Les avis publiés ne représentent pas nécessairement tous les acheteurs.
- Les résultats des expérimentations de performance dépendent de l'environnement d'exécution.

## Conclusion

Ce projet met en évidence l'intérêt de PySpark pour le traitement et l'analyse de données volumineuses. L'utilisation de plusieurs indicateurs permet de mieux comprendre la satisfaction des clients, la réputation des produits et leurs évolutions dans le temps.
