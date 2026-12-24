# ATP World Tour Tennis Data Analysis (2020–2022)

**Rajae Fdili — Questions 1 et 2 du mini-projet I.2.**

## Exécution

Prérequis : Java 11 (configuration IntelliJ existante) ou Java 17, SBT 1.10.7.
Les dépendances Scala 2.12.18, Spark 3.5.1 (Core, SQL et GraphX)
et GraphFrames 0.9.3 sont déclarées dans build.sbt.

Depuis ce dossier :
```bash
sbt "runMain ATPWorldTourGraph"
```

Dans IntelliJ IDEA, sélectionner Java 11 pour le SDK du projet et le JRE SBT,
puis ouvrir sbt Shell et exécuter :
```scala
runMain ATPWorldTourGraph
```

Option : fournir un autre dossier de données (CSV non compressés ou .csv.gz).
```bash
sbt "runMain ATPWorldTourGraph data"
```

La sortie affiche les schémas, les aperçus des deux DataFrames, le nombre de
sommets et d'arêtes, les matchs par année et des triplets lisibles.

## Q1 — Préparation des DataFrames

- Joueurs : id, nom, prénom, pays, date de naissance et caractéristiques.
  L'identifiant reste une chaîne et birthdate est de type DateType (yyyy-MM-dd).
- Matchs : src (vainqueur), dst (perdant), match_id, tournoi, année, date,
  round, ordre et score. tourn_start_date est aussi de type DateType.
- Les dates source sont au format yyyy.MM.dd. Les dates de naissance absentes
  restent nulles. Les profils sont dédupliqués par id.

## Q2 — Construction du GraphFrame

Le graphe représente les participants actifs de 2020 à 2022. Pour éviter
de perdre des matchs, les participants sans fiche dans player_overviews
sont conservés avec leur identifiant comme nom de secours et
profile_available = false. Aucun nom manquant n'est inventé. Les profils
historiques sans match restent dans le DataFrame des joueurs, pas dans le graphe.

### Comptages attendus d'après les CSV source (analyse des données, pas une exécution Spark)

| Indicateur | Valeur |
|---|---:|
| Lignes de profils bruts | 10 912 |
| Identifiants de profils uniques | 10 911 |
| Matchs | 9 725 |
| Participants actifs | 695 |
| Participants avec profil | 359 |
| Participants sans profil | 336 |
| Matchs 2020 | 1 902 |
| Matchs 2021 | 3 858 |
| Matchs 2022 | 3 965 |

## Réutilisation (Aya et Khadija)

Dans une autre application Scala du même projet :
```scala
val graph = ATPWorldTourGraph.loadGraph(spark, "data")
val players = graph.vertices
val matches = graph.edges
```

Le GraphFrame expose notamment :

- vertices : id, name, first_name, last_name, country, birthdate, profile_available
- edges : src, dst, match_id, tourn_id, tourn_name, tourn_start_year,
  tourn_start_date, tourn_round, tourn_round_order, match_order, match_score

Le fichier tournaments_2020-2022.csv (ou sa version .gz) est disponible
pour les questions 7 et 8. Utiliser le couple tourn_id et tourn_start_year
pour joindre les tournois aux matchs.
