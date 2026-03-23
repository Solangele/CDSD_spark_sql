from pyspark.sql import SparkSession
from pyspark.sql.functions import col, avg, round

# session spark
spark = SparkSession.builder.master("local").appName("exo3_df").getOrCreate()

dfMovie = spark.read \
    .option("header", "true") \
    .option("inferSchema", "true") \
    .option("sep", ",")\
    .csv("./data/movie.csv")

dfRating = spark.read \
    .option("header", "true") \
    .option("inferSchema", "true") \
    .option("sep", ",")\
    .csv("./data/rating.csv")

# 1. Charger les données
# 2. Jointure de base
# - Faire un **inner join** entre `ratings` et `movies` sur `movieId`
# - Afficher quelques exemples de notes enrichies avec le titre du film
innerDF = dfRating.join(dfMovie, ["movieId"], "inner")
innerDF.show(25)


# 3. Statistiques globales
# - Calculer le nombre de notes et la moyenne des notes par film
# - Trier par nombre de notes décroissant
dfNotes = dfRating.groupBy("movieId").agg(round(avg("rating"),2).alias("median_rat"))
dfNotes.orderBy(col("median_rat").desc()).show()


# 4. Variantes de jointures
# - **LEFT SEMI** : films qui ont au moins une note
dfLeftSemi = dfMovie.join(dfRating, ["movieId"], "left_semi")
dfLeftSemi.show()


# - **LEFT ANTI** : films sans aucune note
dfAnti = dfMovie.join(dfRating,["movieId"], "anti")
dfAnti.show()


# - **LEFT OUTER** : liste complète des films avec stats si disponibles
# Correction de la syntaxe
dfLeftOuter = dfMovie.join(dfRating, ["movieId"], "left_outer")
dfLeftOuter.show()

# - **FULL OUTER** : diagnostic des clés présentes uniquement dans l’un des deux fichiers
dfFullOuter = dfMovie.join(dfRating, ["movieId"], "full_outer")
dfFullOuter.show()

# 5. Exercices pratiques
# A. **Top 5 global** : films les mieux notés
dfNotes = dfRating.groupBy("movieId").agg(round(avg("rating"),2).alias("median_rat"))
dfNotes.orderBy(col("median_rat").desc()).show(5)