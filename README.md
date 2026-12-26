# Projet final — Apache Spark

**Module : Méga Données II · Big Data Analytics · Année universitaire 2026–2027**  
Université Euromed de Fès (UEMF) — École d’Ingénierie Digitale et d’Intelligence Artificielle (EIDIA)

Ce projet de synthèse explore quatre applications complémentaires d'Apache Spark : l'analyse de graphes, le traitement distribué de données sportives, la régression supervisée et la détection d'intrusions en temps réel.

**Réalisé par :** Rajae Fdili, Khadija Nachid Idrissi et Aya Hamim  
**Encadré par :** Pr. MOUNTASSER Imadeddine

## Sommaire

- [Vue d'ensemble](#vue-densemble)
- [Installation](#installation)
- [1. ATP Finals 2015 — GraphX](#1-atp-finals-2015--graphx)
- [2. ATP World Tour 2020–2022 — GraphFrames](#2-atp-world-tour-20202022--graphframes)
- [3. Estimation des prix Airbnb — Spark MLlib](#3-estimation-des-prix-airbnb--spark-mllib)
- [4. Détection d'intrusions en temps réel](#4-détection-dintrusions-en-temps-réel)
- [Résultats des expérimentations streaming](#résultats-des-expérimentations-streaming)
- [Limites et perspectives](#limites-et-perspectives)

## Vue d'ensemble

| Mini-projet | Technologies | Objectif | Résultat clé |
|---|---|---|---|
| [ATP Finals 2015](projet-final-spark-main/projet1-atp2015) | Scala, GraphX | Modéliser les rencontres et calculer les classements | 8 joueurs, 15 matchs |
| [ATP World Tour 2020–2022](projet-final-spark-main/projet1-atp2020-2022) | Scala, Spark SQL, GraphFrames | Explorer les tournois, les relations de victoire et la centralité | 9 725 matchs, 695 participants |
| [Airbnb](projet-final-spark-main/projet2-airbnb) | Scala, Spark MLlib | Estimer les prix des logements par régression | RMSE test : 196,756 |
| [IDS](projet-final-spark-main/projet4-intrusions) | Scala, PySpark, MLlib, Kafka, HDFS, Streamlit | Détecter et superviser les flux réseau suspects | F1 du Random Forest : 0,9873 |

### Organisation du dépôt

~~~text
projet-final-spark/
├── README.md
└── projet-final-spark-main/
    ├── projet1-atp2015/
    │   ├── build.sbt
    │   └── ATPGraph.scala, AtpTask2.scala, AtpTask3.scala, ...
    ├── projet1-atp2020-2022/
    │   ├── build.sbt
    │   ├── data/
    │   └── src/main/scala/
    ├── projet2-airbnb/
    │   ├── build.sbt
    │   ├── data/
    │   └── src/main/scala/
    └── projet4-intrusions/
        ├── build.sbt
        ├── src/main/scala/             # Préparation et entraînement MLlib
        ├── models.zip                  # Artefacts sauvegardés
        ├── tache2/projet4_tache2/       # Producteur Kafka et inférence
        ├── tache3/                    # Alertes, HDFS, supervision et benchmark
        └── extensions/                # Expérimentations et tableau de bord
~~~

## Installation

Prérequis :

- Java 11 (environnement utilisé pour la validation) ou un JDK compatible avec les versions de Spark déclarées.
- Scala et sbt ; les versions et les dépendances de chaque sous-projet sont définies dans son `build.sbt`.
- Python 3.10/3.11 recommandé pour le projet IDS, Docker Desktop et Docker Compose.
- Accès Internet au premier lancement pour télécharger les dépendances et les images Docker.

~~~bash
git clone https://github.com/RAJAE12300/projet-final-spark.git
cd projet-final-spark/projet-final-spark-main
~~~

Chaque mini-projet est autonome. Ouvrir son dossier dans IntelliJ IDEA ou lancer sbt depuis ce dossier, en utilisant le même JDK pour le projet et le shell sbt.

| Composant | Version déclarée |
|---|---|
| GraphX (ATP Finals 2015) | Spark 3.4.1 / Scala 2.13.16 |
| ATP 2020–2022, Airbnb, IDS batch | Spark 3.5.1 / Scala 2.12.18 |
| GraphFrames | 0.9.3 |
| IDS streaming | PySpark 3.5.3 |
| Kafka | 3.9.0 |
| Hadoop / HDFS | 3.3.6 |

## 1. ATP Finals 2015 — GraphX

Le tournoi est représenté par un **multigraphe orienté**. Les sommets représentent les joueurs ; chaque arête relie le vainqueur au perdant et porte la phase du tournoi et son poids.

Fonctionnalités : construction du graphe, résultats par groupe et par phase, attribution de points, détection des confrontations répétées, bilan des victoires et défaites et PageRank sur le graphe inversé.

Depuis `projet1-atp2015/` :

~~~bash
sbt "runMain ATPGraph"
sbt "runMain AtpTask2"
sbt "runMain AtpTask3"
~~~

### Résultats

- 8 joueurs et 15 rencontres.
- Djokovic et Federer se sont affrontés deux fois.
- David Ferrer et Tomas Berdych n'ont remporté aucun match.
- Novak Djokovic remporte le tournoi et occupe la première place selon PageRank.

| Rang | Joueur | Victoires | PageRank |
|---:|---|---:|---:|
| 1 | Novak Djokovic | 4 | 3,383107 |
| 2 | Roger Federer | 4 | 3,266508 |
| 3 | Rafael Nadal | 3 | 0,390947 |

Le PageRank évalue la structure des confrontations et apporte une information complémentaire au nombre de victoires.

## 2. ATP World Tour 2020–2022 — GraphFrames

Construction de DataFrames typés à partir des CSV de joueurs, matchs et tournois. Le graphe permet d'extraire des sous-graphes par tournoi, d'analyser les groupes et les phases de qualification, puis de construire des classements sur les tournois majeurs.

Depuis `projet1-atp2020-2022/` :

~~~bash
sbt "runMain ATPWorldTourGraph"
sbt "runMain ATPFinalsAnalysis"
sbt "runMain ATPRankingAnalysis"
~~~

| Indicateur | Valeur |
|---|---:|
| Profils de joueurs uniques dans les données | 10 911 |
| Participants actifs dans le graphe | 695 |
| Participants avec profil disponible | 359 |
| Participants sans profil disponible | 336 |
| Matchs en 2020 | 1 902 |
| Matchs en 2021 | 3 858 |
| Matchs en 2022 | 3 965 |
| Total des matchs | 9 725 |

Les profils absents sont conservés avec leur identifiant afin de ne pas supprimer les rencontres associées. Les résultats par année et les comptages sont établis à partir des fichiers sources.

[Documentation du sous-projet GraphFrames](projet-final-spark-main/projet1-atp2020-2022/README.md)

## 3. Estimation des prix Airbnb — Spark MLlib

Le jeu de données contient 4 804 annonces de San Francisco. L'objectif est de prédire le prix à partir des caractéristiques du logement.

Le pipeline applique l'imputation des valeurs numériques manquantes, l'indexation et l'encodage des variables catégorielles, l'assemblage des features puis un RandomForestRegressor. Le modèle est optimisé par validation croisée à trois plis sur l'ensemble d'entraînement ; le test est conservé séparément.

Depuis `projet2-airbnb/` :

~~~bash
sbt "runMain AirbnbPreprocessing"
sbt "runMain AirbnbPipeline"
sbt "runMain AirbnbTask3"
~~~

### Résultats sur le test

| Indicateur | Valeur |
|---|---:|
| Observations d'entraînement | 3 883 |
| Observations de test | 921 |
| Meilleurs hyperparamètres | 40 arbres, profondeur 9 |
| RMSE de validation croisée | 371,1681 |
| RMSE du test | 196,7560 |
| MAE du test | 93,7859 |
| R² du test | 0,2396 |
| RMSE de référence (prix moyen du train) | 225,8397 |
| Réduction de la RMSE | 12,88 % |

Le modèle améliore la référence, mais une partie importante de la variance des prix reste inexpliquée. Les prix extrêmes pénalisent davantage la RMSE.

## 4. Détection d'intrusions en temps réel

Classification binaire des flux réseau CICIDS2017 en `BENIGN` ou `ATTACK`. Le modèle entraîné hors ligne dans Spark MLlib est sauvegardé puis chargé dans Spark Structured Streaming pour analyser les événements diffusés par Kafka.

### Architecture

~~~mermaid
flowchart TD
    A["CICIDS2017"] --> B["Job 1 · Nettoyage et préparation"]
    B --> C["Job 2 · Entraînement et évaluation MLlib"]
    C --> D["Pipeline Random Forest sauvegardé"]
    B --> E["Jeu de test indépendant"]
    E --> F["Job 3 · Producteur Kafka"]
    F --> G["Topic network-events"]
    G --> H["Job 4 · Spark Structured Streaming"]
    D --> H
    H --> I["Topic network-predictions"]
    H --> J["Topic network-invalid"]
    I --> K["Job 5 · Filtrage et alertes"]
    K --> L["Topic intrusion-alerts"]
    I --> M["HDFS · Prédictions"]
    K --> N["HDFS · Alertes"]
    I --> O["Job 6 · Fenêtres de 10 s"]
    O --> P["HDFS · Agrégats et checkpoints"]
    M --> Q["Supervision et tableau de bord Streamlit"]
~~~

### Apprentissage hors ligne

Après nettoyage, 2 827 677 flux sont disponibles. Le pipeline utilise 78 variables explicatives et une cible binaire, exclue des variables d'entrée.

| Modèle | Accuracy | Précision | Rappel | F1 |
|---|---:|---:|---:|---:|
| Logistic Regression | 0,9362 | 0,8485 | 0,8225 | 0,8353 |
| Decision Tree | 0,9947 | 0,9792 | 0,9941 | 0,9866 |
| **Random Forest** | **0,9950** | **0,9917** | 0,9829 | **0,9873** |

Le Random Forest non pondéré est retenu pour son compromis précision-rappel et son taux de faux positifs d'environ 0,20 %. Les artefacts de transformation et de prédiction sont réutilisés lors de l'inférence.

Pour réentraîner le modèle, placer les CSV GeneratedLabelledFlows avec les en-têtes et les métadonnées réseau dans `data/` du projet IDS, puis exécuter :

~~~bash
sbt "runMain IntrusionPreparation"
sbt "runMain IntrusionSplit"
sbt "runMain IntrusionModeling"
sbt "runMain IntrusionDecisionTree"
sbt "runMain IntrusionRandomForest"
~~~

Le nettoyage et l'entraînement nécessitent le dataset d'origine, non inclus dans le dépôt. Il est également possible d'utiliser directement le modèle disponible dans `models.zip`, sans refaire l'entraînement.

### Démarrage rapide de la démonstration IDS (Windows PowerShell)

Depuis `projet4-intrusions/`, utiliser un environnement Python dédié, Java 11 et Docker Desktop démarré. Préparer les dépendances :

~~~powershell
python -m pip install -r tache2/projet4_tache2/requirements.txt
python -m pip install setuptools==75.8.0 streamlit
Expand-Archive -Path models.zip -DestinationPath . -Force
docker compose -f tache2/projet4_tache2/docker-compose.yml up -d
docker compose -f tache3/docker-compose.hdfs.yml up -d
~~~

Si Python pointe vers une installation Spark externe incompatible, retirer `SPARK_HOME` de la session et utiliser le PySpark de l'environnement Python installé. Conserver le même interpréteur dans tous les terminaux.

Créer les topics après le démarrage de Kafka :

~~~powershell
foreach ($topic in @("network-events", "network-predictions", "network-invalid", "intrusion-alerts")) {
    docker exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --create --if-not-exists --topic $topic --partitions 3 --replication-factor 1
}
docker exec ids-hdfs hdfs dfsadmin -report
~~~

Après vérification du DataNode et sortie du safe mode, préparer le répertoire HDFS du laboratoire :

~~~powershell
docker exec ids-hdfs hdfs dfsadmin -safemode get
docker exec ids-hdfs hdfs dfs -mkdir -p /ids
docker exec ids-hdfs hdfs dfs -chmod 777 /ids
~~~

Les droits ouverts et le broker unique sont réservés au laboratoire local.

**Données de rejeu :** fournir le split de test indépendant au format Parquet dans `data/test.parquet`, avec ses métadonnées réseau et ses labels. Après un entraînement local, le split est généré dans `cleaned/test.parquet` ; adapter le chemin des commandes ou copier ce dossier dans `data/`. Les labels servent à l'évaluation et non à la prédiction.

Dans trois terminaux distincts, depuis le dossier IDS et avec le même environnement Python :

1. Lancer les alertes et les agrégats :

   ~~~powershell
   python tache3/alert_monitoring.py
   ~~~

2. Démarrer la détection avec le modèle réel :

   ~~~powershell
   python tache3/run_detection.py --model models/rf_pipeline --classes BENIGN ATTACK --label-col is_attack --starting-offsets earliest
   ~~~

3. Rejouer 600 événements de test (10 événements/s, proportion demandée d'attaques de 30 %) :

   ~~~powershell
   python tache2/projet4_tache2/producer.py --data data/test.parquet --rate 10 --max-events 600 --attack-ratio 0.3 --keep-label
   ~~~

Attendre que les requêtes Streaming soient actives avant de lancer le producteur. Pour une nouvelle expérience indépendante, utiliser des topics et checkpoints distincts ; les checkpoints existants reprennent les offsets sauvegardés.

### Supervision et vérification

~~~powershell
python tache3/supervision.py
docker exec ids-hdfs hdfs dfs -ls -R /ids/alertes
docker exec ids-hdfs hdfs dfs -ls -R /ids/fenetres
docker exec kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server localhost:9092 --topic intrusion-alerts --from-beginning --max-messages 3
~~~

| Répertoire HDFS | Contenu |
|---|---|
| `/ids/predictions` | Prédictions et informations de validation |
| `/ids/alertes` | Alertes suspectes |
| `/ids/fenetres` | Agrégations temporelles clôturées |
| `/ids/checkpoints` | État des requêtes de supervision |

Le test intégré du 26 décembre 2026 a produit **600 prédictions valides**, dont 491 normales et 109 suspectes (18,17 %). Aucun doublon potentiel ni prédiction invalide n'a été relevé dans cette supervision. La part d'alertes prédites ne constitue pas, à elle seule, une mesure de précision.

### Tableau de bord interactif

Le tableau de bord utilise un snapshot des prédictions conservées dans HDFS et fournit les volumes de trafic, la distribution des classes, la chronologie des alertes, les principales sources, des filtres temporels et un export CSV.

~~~powershell
python extensions/export_dashboard.py
python -m streamlit run extensions/dashboard.py --server.address 127.0.0.1
~~~

Ouvrir [http://localhost:8501](http://localhost:8501) (ou l'URL indiquée par Streamlit). Relancer l'export pour actualiser le snapshot lorsque de nouvelles prédictions ont été persistées.

## Résultats des expérimentations streaming

Les mesures suivantes ont été obtenues le 26 décembre 2026 sur un poste local avec quatre cœurs Spark, en rejouant le même échantillon de 600 flux par scénario, avec des topics et checkpoints isolés. Ces benchmarks concernent le Job 4, et non le débit de l'ensemble des requêtes HDFS et de supervision.

### Triggers et partitions Kafka

~~~powershell
python tache3/benchmark_streaming.py
~~~

| Trigger | Partitions d'entrée | Débit de traitement (év./s) | Latence moyenne (s) | Batches dépassant le trigger |
|---:|---:|---:|---:|---:|
| 1 s | 3 | 11,846 | 3,746 | 22 |
| 5 s | 3 | 22,103 | 4,368 | 0 |
| 10 s | 3 | 36,944 | 7,207 | 0 |
| 5 s | 1 | 17,133 | 4,993 | 0 |
| 5 s | 6 | 10,786 | 6,487 | 3 |

Chaque scénario contient 600 événements valides et 181 prédictions suspectes. Le trigger de 5 secondes et les trois partitions offrent un compromis adapté à la configuration testée. Six partitions n'améliorent pas systématiquement le débit sur un poste à quatre cœurs.

### Débits de publication — extension facultative validée

~~~powershell
python extensions/rate_experiments.py
~~~

| Débit cible (év./s) | Débit de traitement (év./s) | Débit de bout en bout (év./s) | Latence moyenne (s) |
|---:|---:|---:|---:|
| 10 | 21,332 | 9,204 | 4,451 |
| 25 | 53,443 | 19,532 | 4,191 |
| 50 | 80,526 | 33,742 | 4,276 |

Les trois essais ont traité 600 événements valides, avec 181 suspects et zéro invalide chacun. Le trigger reste fixé à 5 secondes et le topic d'entrée à trois partitions.

Le débit de traitement est calculé à partir du temps cumulé des micro-batches actifs ; le débit de bout en bout tient compte de la durée totale de l'expérience. Ces mesures ne garantissent pas une capacité maximale en production.

Les résultats détaillés (CSV) sont générés localement par les scripts. Ne pas ajouter au dépôt les snapshots réseau ou les fichiers contenant les données brutes de trafic.

### Documentation détaillée

- [Kafka et détection en temps réel](projet-final-spark-main/projet4-intrusions/tache2/projet4_tache2/README.md)
- [Alertes, stockage HDFS et supervision](projet-final-spark-main/projet4-intrusions/tache3/README.md)
- [Extensions et commandes expérimentales](projet-final-spark-main/projet4-intrusions/extensions/README.md)

## Limites et perspectives

- Les graphes ATP reposent sur les profils et matchs disponibles ; certains profils sont incomplets.
- Le modèle Airbnb améliore la référence sans expliquer toute la variance des prix.
- Le modèle IDS est binaire : il ne distingue pas les familles d'attaques dans ses prédictions.
- La plateforme locale Kafka/HDFS à un seul nœud ne constitue pas une infrastructure hautement disponible. Des doublons peuvent apparaître après une reprise ; les identifiants et checkpoints permettent leur contrôle.
- Les résultats de streaming dépendent du matériel, du volume, du partitionnement et de la charge concurrente.
- Les extensions de comparaison des modèles, classification multiclasses, détection non supervisée et réentraînement périodique sont documentées dans le dossier extensions ; leur validation nécessite les jeux d'entraînement ou de nouvelles données validées. Aucun résultat non mesuré n'est présenté.

## Conclusion

Ce projet met en œuvre les principales capacités d'Apache Spark : traitement distribué avec Spark SQL, analyse de graphes, apprentissage automatique et inférence en flux continu. L'intégration Kafka–Spark–HDFS, les comparaisons expérimentales et le tableau de bord illustrent une chaîne complète de traitement et de supervision des données.
