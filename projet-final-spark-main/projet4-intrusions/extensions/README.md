# Extensions facultatives — IDS

Scripts indépendants du pipeline de production et du benchmark des triggers et partitions.
Ils n'écrasent ni le modèle binaire, ni les topics de démonstration, ni les checkpoints HDFS.
Les résultats réels sont générés dans extensions/results/ (ignoré par Git).
Attendre la fin du benchmark courant pour ne pas fausser les mesures ni saturer la RAM.

## Prérequis (PowerShell depuis projet4-intrusions)

Docker Desktop démarré, Java 11 et environnement PySpark existant.

    $python = "$env:USERPROFILE\spark-ids-venv\Scripts\python.exe"
    $env:PYSPARK_PYTHON = $python
    $env:PYSPARK_DRIVER_PYTHON = $python

## 1. Tableau de bord et filtres temporels

Lire les prédictions réelles conservées sur HDFS dans /ids/predictions.

    & $python extensions/export_dashboard.py
    & $python -m pip install streamlit
    & $python -m streamlit run extensions/dashboard.py --server.address 127.0.0.1

Ouvrir l'URL locale affichée. Le tableau présente volumes normal/suspect, classes,
fenêtres temporelles, sources IP, confiance et alertes détaillées.
Il propose des filtres de date/heure UTC, classe et source, ainsi qu'un export CSV.
Les valeurs proviennent du snapshot HDFS, non de données synthétiques.
Relancer l'export depuis un autre terminal lorsque les nouvelles prédictions sont persistées,
puis cliquer sur « Actualiser l'affichage ». Par défaut le snapshot est limité aux 100 000
prédictions les plus récentes. Les fichiers locaux peuvent contenir des informations de trafic ;
ne pas les publier ni les ajouter au dépôt.

## 2. Étude multiclasses et comparaison des modèles

Utiliser le fichier d'entraînement original cleaned/train.parquet
(partagé par le groupe dans cleaned.zip si l'archive le contient) et le test indépendant
déjà extrait data/test.parquet. Vérifier :

    Test-Path cleaned/train.parquet
    Test-Path data/test.parquet

Ne pas réutiliser les données de test pour entraîner le modèle. Si train.parquet manque,
récupérer le split d'origine auprès du groupe.

    & $python extensions/offline_experiments.py --mode multiclass
    & $python extensions/offline_experiments.py --mode compare
    & $python extensions/offline_experiments.py --mode anomaly

Ou exécuter les trois opérations successivement :

    & $python extensions/offline_experiments.py --mode all

- Multiclasse : Random Forest Spark, 78 caractéristiques, échantillon stratifié, classes
  apprises sur le train seulement. Export du modèle, accuracy, F1 macro et pondéré,
  scores par famille et matrice de confusion. Les classes absentes du train sont signalées
  et ne font pas partie de l'évaluation multiclasses.
- Comparaison : LR, Decision Tree et RF sur cinq échantillonnages (5 000, 10 000 et 20 000
  lignes visées à 35 % d'attaques ; 10 000 lignes visées à 20 % et 50 % d'attaques).
  L'échantillonnage Spark est probabiliste : volume et ratio réels enregistrés.
  Les modèles sont évalués sur le même échantillon de test indépendant, graine fixe.
- Anomalies : KMeans sur les caractéristiques sans label, k=4 ; distance au centroïde
  et seuil fixé au 95e percentile du train. Label utilisé uniquement pour l'évaluation.
- Pour une machine limitée, diminuer --base, --per-family et --test-size. Temps réel enregistré.

## 3. Comparaison des débits de publication

Le benchmark obligatoire compare déjà 1/5/10 secondes et 1/3/6 partitions.
Celui-ci isole le débit d'entrée : même échantillon de 600 flux, même modèle,
trois partitions, trigger 5 secondes et échauffement exclu des mesures.

    & $python extensions/rate_experiments.py

Les trois débits cibles sont 10, 25 et 50 événements/s. Les CSV comprennent les
durées réelles, le débit, la latence et les comptes. Topics/checkpoints distincts.

## 4. Stratégie de réentraînement périodique

Quand un nouveau jeu étiqueté et validé est disponible, le diviser en train et
validation indépendants, sans réutiliser le test historique ni mélanger les captures.
Vérifier la qualité des labels, les valeurs invalides, l'absence de fuite et le schéma.
Après validation humaine, exécuter :

    & $python extensions/offline_experiments.py --mode retrain --train "validated/new_train.parquet" --test "validated/new_validation.parquet" --validated-new-data

Le modèle candidat est sauvegardé avec un identifiant/version temporel. Le modèle de
référence et le candidat sont évalués sur le même nouveau jeu de validation. Le critère
de passage exige F1 candidat >= F1 de référence et taux de faux positifs candidat <=
taux de référence ; le manifeste enregistre la décision. Le modèle actif n'est jamais
remplacé automatiquement. Sans modèle de référence, la revue est requise.
Une tâche mensuelle Windows peut lancer la procédure uniquement après validation
des nouveaux fichiers. Conserver les anciens modèles pour retour arrière. L'exécution
d'un réentraînement sur de nouvelles données reste conditionnée à leur disponibilité.

## Livrables

- multiclass_summary.json, multiclass_by_family.csv, multiclass_confusion.csv
- model_comparison.csv
- anomaly_summary.json
- summary.csv dans le dossier rates-...
- snapshot de supervision (dashboard.parquet) et captures de l'interface
- retraining_manifest.json seulement quand le nouveau jeu validé existe.

Les résultats doivent être observés après exécution réelle avant d'être intégrés au rapport.
