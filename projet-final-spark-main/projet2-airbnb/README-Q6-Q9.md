# Estimation du prix Airbnb — Questions 6 à 9

Rajae Fdili — Optimisation du pipeline Random Forest construit par Khadija
à partir du prétraitement d'Aya.

## Exécution

Java 11 (configuration IntelliJ déjà validée) ou Java 17, Spark 3.5.1,
Scala 2.12.18 et SBT 1.10.7.

Dans le dossier projet2-airbnb, ouvrir le sbt Shell IntelliJ :
```scala
runMain AirbnbTask3
```

Ou, avec SBT installé :
```bash
sbt "runMain AirbnbTask3"
```

## Méthodologie

- Q6 : séparer 80 % entraînement et 20 % test ; répartir l'entraînement
  en 3 plis déterministes par hash de l'identifiant de l'annonce. Pour chaque
  pli, deux plis servent à l'entraînement et le troisième à la validation.
- Q7 : quatre combinaisons Random Forest : nombre d'arbres 20/40,
  profondeur maximale 5/9 ; le pipeline partagé est ajusté intégralement
  dans chaque pli pour éviter les fuites de données.
- Q8 : CrossValidator, métrique RMSE, 12 ajustements de validation.
  Spark réajuste ensuite le meilleur pipeline sur tout l'entraînement.
- Q9 : prédictions sur le test jamais utilisé pour choisir les paramètres.
  Calcul de RMSE, MAE, R² et comparaison au prix moyen de l'entraînement.

Le jeu de données source contient 4 804 annonces, dont 10 à prix nul ;
les prix vont de 0 à 10 000, avec une médiane de 150.
Ces valeurs sont conservées pour respecter le prétraitement demandé ;
les valeurs extrêmes peuvent augmenter la RMSE. Le modèle est évalué
sur les données fournies, sans prétendre estimer un prix commercial réel.

## Intégration

AirbnbPipeline.buildPipeline() expose les mêmes stages que le code Q3-Q5,
sans changer le fonctionnement du main AirbnbPipeline. Le nouveau main
AirbnbTask3 réutilise directement ces stages. Les scores effectifs
seront obtenus lors de l'exécution Spark.
