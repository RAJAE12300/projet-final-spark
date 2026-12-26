# Projet 4 — Tâche 3 : alertes et supervision (Jobs 5 et 6)

**Rajae Fdili**

## Intégration

```text
CICIDS2017 -> Job 3 (Kafka network-events)
           -> Job 4 (modèle MLlib, network-predictions)
           -> Job 5 (intrusion-alerts + HDFS)
           -> Job 6 (fenêtres de 10 s et supervision)
```

Les deux programmes PySpark exploitent directement les prédictions du Job 4. Les
classes sont celles du modèle : BENIGN et ATTACK avec le Random Forest binaire.
Aucune étiquette réelle n'est utilisée par ces deux jobs.

### Job 5

- Vérification du JSON, de l'identifiant, de l'heure de publication et de la
  cohérence entre la classe prédite et l'indicateur de suspicion.
- Publication Kafka dans `intrusion-alerts` des seules prédictions suspectes.
- Enregistrement en Parquet sur HDFS avec partitionnement quotidien UTC.
- Conservation de l'identifiant, de la date originale du flux, de la date de
  publication, des IP source/destination, du protocole, de la classe et de la
  confiance (si disponible). Une IP absente reste inconnue.
- Checkpoints sur HDFS, distincts pour chaque requête de streaming.

### Job 6

- Fenêtres temporelles fixes de 10 secondes sur `published_at`, l'heure du
  rejeu. Le champ `event_time` représente la date historique de CICIDS2017.
- Nombre total de flux analysés, nombre normal/suspect, pourcentage suspect,
  évolution temporelle, distribution des classes et des intrusions, IP sources
  les plus fréquentes.
- Les fenêtres clôturées sont enregistrées sur HDFS avec un watermark de 20 s
  pour accepter les arrivées tardives. Une fenêtre est clôturée quand le
  watermark dépasse sa fin. Les dernières fenêtres peuvent rester ouvertes
  si la source cesse d'émettre des événements.
- Le tableau de supervision relit les prédictions déjà persistées à chaque
  actualisation : il inclut aussi les fenêtres encore ouvertes, et les données
  tardives conservées dans l'historique. Les deux vues peuvent donc différer.
  Seules les fenêtres contenant des événements sont affichées.

## Lancement (Windows PowerShell, depuis le dossier projet4-intrusions)

Prérequis : Docker Desktop démarré, Java 11 ou 17 (pas Java 23), Python 3.10/3.11,
accès Internet au premier lancement (dépendances et images Docker).
Python 3.12 a également été utilisé lors de la validation sur Windows, avec
`setuptools==75.8.0` pour fournir distutils à PySpark ML.

### 1. Environnement et Kafka

```powershell
python -m pip install -r tache2/projet4_tache2/requirements.txt
java -version
docker compose -f tache2/projet4_tache2/docker-compose.yml up -d
```

Si les topics ne sont pas encore créés, après le démarrage du broker :

```powershell
foreach ($topic in @("network-events", "network-predictions", "network-invalid", "intrusion-alerts")) {
    docker exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --create --if-not-exists --topic $topic --partitions 3 --replication-factor 1
}
```

### 2. HDFS

```powershell
docker compose -f tache3/docker-compose.hdfs.yml up -d
docker exec ids-hdfs hdfs dfsadmin -report
```

Attendre que le rapport affiche un DataNode actif et que le NameNode sorte
du safe mode :

```powershell
docker exec ids-hdfs hdfs dfsadmin -safemode get
docker exec ids-hdfs hdfs dfs -mkdir -p /ids
docker exec ids-hdfs hdfs dfs -chmod 777 /ids
```

Le cluster Hadoop de développement possède un NameNode et un DataNode dans
un conteneur. Les données et checkpoints survivent aux redémarrages via un
volume Docker. Les ports sont exposés uniquement en local. L'interface du
NameNode est accessible sur http://localhost:9870. Les droits de /ids sont
ouverts pour ce laboratoire local, pas pour un déploiement de production.

### 3. Alertes et supervision

Terminal 1 (Jobs 5 et 6, démarrer avant le producteur) :

```powershell
python tache3/alert_monitoring.py
```

Terminal 2 (tableau de supervision, actualisation toutes les 10 s après chaque calcul) :

```powershell
python tache3/supervision.py --watch 10
```

### 4. Modèle réel et trafic

Si les Jobs 3 et 4 tournent déjà, ne pas les redémarrer : les Jobs 5 et 6
lisent leur topic de sortie. Sinon, extraire le modèle de Khadija (si nécessaire) :

```powershell
Expand-Archive -Path models.zip -DestinationPath . -Force
Get-ChildItem -Recurse -Directory -Filter rf_pipeline
```

Terminal 3 (adapter le chemin selon le résultat de Get-ChildItem) :

```powershell
python tache2/projet4_tache2/streaming_detection.py --model models/rf_pipeline --classes BENIGN ATTACK --starting-offsets earliest
```

Sur Windows, si le chargement des métadonnées du modèle Scala échoue avec
`Python worker exited unexpectedly`, utiliser le lecteur JVM de MLlib, sans
modifier le Job 4 :

```powershell
python -m pip install setuptools==75.8.0
Remove-Item Env:SPARK_HOME -ErrorAction SilentlyContinue
python tache3/run_detection.py --model models/rf_pipeline --classes BENIGN ATTACK --label-col is_attack --starting-offsets earliest
```

Utiliser le même interpréteur Python que pour les dépendances (activer le
venv ou appeler directement son python.exe). Pour le test fourni par Khadija,
décompresser test.parquet.zip dans data/ puis passer
`--data data/test.parquet` au producteur.

Le Job 4 garde son checkpoint local par défaut (`checkpoints/detection`).
Les Jobs 5 et 6 utilisent leurs propres checkpoints HDFS.

Terminal 4 (adapter le chemin au fichier de test CICIDS2017) :

```powershell
python tache2/projet4_tache2/producer.py --data "C:/chemin/GeneratedLabelledFlows" --rate 50 --max-events 3000
```

Préférer les données de test non utilisées à l'entraînement, avec Source IP,
Destination IP, Protocol et Timestamp. Le modèle binaire ne peut pas
identifier précisément DoS, PortScan, etc. : la catégorie prédite est ATTACK.
Le modèle de démonstration de la tâche 2 n'est pas un modèle entraîné sur
CICIDS2017 ; ne pas présenter ses résultats comme une évaluation réelle.

### 5. Consulter les données

```powershell
docker exec kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server localhost:9092 --topic intrusion-alerts --from-beginning --max-messages 5
docker exec ids-hdfs hdfs dfs -ls -R /ids/alertes
docker exec ids-hdfs hdfs dfs -ls -R /ids/fenetres
docker exec ids-hdfs hdfs dfs -ls /ids/checkpoints
```

| Répertoire HDFS | Contenu |
|---|---|
| /ids/predictions/storage_date=... | Historique des prédictions, y compris les erreurs de validation |
| /ids/alertes/storage_date=... | Alertes suspectes |
| /ids/fenetres/storage_date=... | Statistiques des fenêtres clôturées |
| /ids/checkpoints/ | État, offsets et progression des requêtes |

Les événements invalides détectés avant prédiction par le Job 4 restent
dans `network-invalid` ; ils ne figurent pas dans le total analysé du Job 6.

## Partitions Kafka et performances

Trois partitions par topic permettent jusqu'à trois tâches de lecture
Kafka en parallèle par micro-batch (avec suffisamment de cœurs). La clé
event_id répartit les flux d'Aya ; la clé alert_id répartit les alertes.
Le nombre de partitions de shuffle Spark est configurable séparément avec
`--partitions` (3 par défaut). Le facteur de réplication de 1 correspond à
l'unique broker de développement ; il ne fournit pas de haute disponibilité.

Le fichier `tache3/metrics.csv` contient par requête et par micro-batch :
nombre de lignes lues, débit d'entrée, débit de traitement et durée du
trigger en millisecondes. Les quatre requêtes lisent le même topic
indépendamment : il ne faut pas additionner leurs nombres de lignes pour
calculer le volume unique.

Pour étudier l'impact des partitions, utiliser des topics et répertoires
HDFS distincts plutôt que supprimer ceux du groupe :

1. Créer des topics `network-predictions-p1`, `network-predictions-p3`,
   `network-predictions-p6` avec 1, 3 et 6 partitions, respectivement, ainsi
   que les topics d'alertes correspondants.
2. Rejouer exactement le même fichier, au même débit et avec le même modèle,
   dans chaque expérience (Job 4 : `--output-topic`, checkpoint distinct
   et topic d'entrée distinct ; producteur : `--topic`).
3. Lancer, pour chaque p, les Jobs 5 et 6 avec des chemins distincts ;
   conserver les autres paramètres constants. Exemple avec 3 partitions :

```powershell
python tache3/alert_monitoring.py --input-topic network-predictions-p3 --alert-topic intrusion-alerts-p3 --hdfs-root hdfs://localhost:8020/ids-p3 --partitions 3 --metrics tache3/metrics-p3.csv
```

   Créer au préalable `/ids-p3` dans HDFS et lui donner les droits nécessaires,
   comme pour /ids.
4. Comparer, pour la requête `alertes_kafka`, les débits mesurés sur les
   batches non vides, les durées, et les tâches visibles dans Spark UI.
   Utiliser le même volume total et plusieurs répétitions pour réduire l'effet
   du démarrage et du cache. Le gain dépend du CPU, des écritures HDFS, du
   nombre de requêtes concurrentes et de la charge ; six partitions ne sont
   pas nécessairement plus rapides que trois.

Aucune mesure n'est préremplie ; les valeurs proviennent de l'exécution réelle.

## Reprise et limites

Le redémarrage avec les mêmes checkpoints reprend les offsets sauvegardés.
`--starting-offsets` ne s'applique qu'à un nouveau checkpoint. Pour une autre
expérience, choisir un nouveau répertoire HDFS et des topics séparés. Ne pas
effacer les checkpoints ou utiliser `docker compose down -v` si l'historique
doit être conservé.

Le sink Kafka offre une livraison au moins une fois : des doublons sont
possibles après incident. L'identifiant d'alerte est calculé à partir du
couple event_id / published_at afin de distinguer les rejeux intentionnels.
Les consommateurs peuvent dédupliquer sur cette clé. Les statistiques
comptent les messages valides (les doublons potentiels sont signalés dans
le tableau). Les écritures Kafka et Parquet sont indépendantes et non
transactionnelles entre elles. Les checkpoints sont durables, mais cette
installation locale à un seul DataNode n'est pas hautement disponible.


## Validation du 26 décembre 2026

Rejeu de 600 flux du jeu de test de Khadija, débit cible de 10 flux/s,
proportion d'attaques demandée au producteur de 30 %, modèle Random Forest
binaire, 3 partitions Kafka et fenêtre de 10 s. Le tableau de supervision
sur l'historique HDFS a affiché les résultats suivants :

| Indicateur | Valeur observée |
|---|---:|
| Publications réussies | 600 |
| Prédictions valides analysées | 600 |
| BENIGN | 491 |
| ATTACK | 109 |
| Part suspecte prédite | 18,17 % |
| Prédictions invalides | 0 |
| Doublons potentiels | 0 |
| Alertes attribuées à la source 172.16.0.1 | 109 |

| Début de fenêtre (UTC) | Total | Normaux | Suspects |
|---|---:|---:|---:|
| 06:10:50 | 229 | 183 | 46 |
| 06:11:00 | 100 | 84 | 16 |
| 06:11:10 | 100 | 85 | 15 |
| 06:11:20 | 100 | 82 | 18 |
| 06:11:30 | 71 | 57 | 14 |

Le débit de rejeu n'était pas parfaitement constant au démarrage, et la
première fenêtre est plus chargée. La proportion de prédictions ATTACK ne
mesure pas à elle seule la précision du modèle : elle ne doit pas être
confondue avec la proportion d'attaques demandée au producteur. La comparaison
expérimentale de 1, 3 et 6 partitions reste à effectuer.
