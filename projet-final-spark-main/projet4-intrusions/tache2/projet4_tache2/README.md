# Projet 4, tâche 2 : Jobs 3 et 4 (Kafka et détection en temps réel)

## Lancement
Prérequis : Python, Java (17 pour Spark 3.5), Docker. Accès Internet au premier lancement
(Spark télécharge le connecteur Kafka).

    pip install -r requirements.txt
    docker compose up -d
    ./create_topics.sh
    python make_demo_model.py          # modèle jouet, en attendant le vrai

Terminal 1 (détection, à démarrer en premier) :

    python streaming_detection.py --model demo/model

Terminal 2 (producteur) :

    python producer.py --data demo/flows.csv --rate 50 --attack-ratio 0.3 --invalid-ratio 0.02

Voir les résultats :

    docker exec kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server localhost:9092 \
      --topic network-predictions --from-beginning --max-messages 5

## Avec le vrai modèle (Khadija, Jobs 1 et 2)
- Tout le prétraitement appris doit être dans le `PipelineModel` sauvegardé. Ce qui est fait hors
  pipeline (conversion, renommage, remplissage) n'est pas rejoué au streaming.
- La version de Spark doit être compatible avec celle qui a sauvegardé le modèle. Un modèle
  sauvegardé en Scala avec des étapes standard de MLlib se charge en PySpark.
- Les colonnes attendues sont lues dans le modèle. Les noms sont comparés sans espaces,
  ponctuation ni majuscules.
- Si le label a été encodé hors pipeline, préciser l'ordre : `--classes BENIGN ATTACK`.
- Données : utiliser l'archive GeneratedLabelledFlows. MachineLearningCSV n'a pas les adresses IP.
  Le jeu de test préparé doit garder Source IP, Destination IP, Protocol et Timestamp.
  Publier le jeu de test évite de rejouer des lignes d'entraînement.

## Format de sortie (contrat avec Rajae, Jobs 5 et 6)
Topic `network-predictions`, clé = `event_id`, valeur JSON :
`event_id, event_time, published_at, src_ip, dst_ip, protocol, predicted_class, is_suspect,
confidence, true_label, processed_at` (les champs vides sont omis du JSON).

- Job 5 : filtrer `is_suspect = true`, publier dans `intrusion-alerts`, écrire dans HDFS.
- Job 6 : utiliser `published_at` pour les fenêtres de 10 s (`event_time` date de 2017).

## Événements invalides
Ils vont dans `network-invalid` avec le motif (`json_illisible`, `event_id_manquant`,
`champs_invalides:...`) et le message brut. Le flux continue. Une valeur manquante, non
numérique, NaN, infinie ou une catégorie inconnue provoque le rejet.

## Choix du trigger
5 s par défaut : un compromis de départ, inférieur à la fenêtre de 10 s du Job 6, qui évite de
lancer trop de petits jobs. À confirmer par `./run_experiments.sh demo/model` (1, 5 et 10 s),
avec le producteur à débit constant. `metrics.csv` donne par micro-batch le temps de traitement,
le débit et la latence entre publication et prédiction. La durée du trigger ne garantit pas la
latence. Si `processing_s` dépasse le trigger, le traitement prend du retard.

## Partitions (à justifier avec Rajae)
3 partitions par topic : jusqu'à 3 tâches de lecture en parallèle par micro-batch, adapté à un
poste local. La clé `event_id` répartit les messages. Pour mesurer l'impact : recréer
`network-events` avec 1 puis 3 et 6 partitions et comparer `rows_per_s` à fort débit
(par exemple `--rate 2000`). L'ordre n'est garanti qu'à l'intérieur d'une partition.

## Limites
- Livraison au moins une fois : après un redémarrage, des doublons sont possibles. Dédupliquer
  sur `event_id`.
- Le checkpoint est local par défaut. Pour HDFS : `--checkpoint hdfs://hote:port/chemin`.
  Changer de checkpoint pour repartir de zéro.
- Le producteur avec `--attack-ratio` charge un échantillon par classe et répète des lignes
  (mêmes `event_id`). Sans cette option, les lignes sont lues dans l'ordre.

## Test sans Kafka
    python tests/test_offline.py
