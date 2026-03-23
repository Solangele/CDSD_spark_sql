from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.window import Window
from pyspark.sql.functions import  col, abs as abs_spark
from pyspark.sql.types import StructField, StructType, StringType


# Initialisation
spark = SparkSession.builder.master("local").appName("tp3").getOrCreate()
spark.sparkContext.setLogLevel("ERROR")

df = spark.read.csv("data/resultats_natation.csv", header=True, inferSchema=True)

# ## Partie 1 : Nettoyage des données
# ### Problèmes à corriger :

# 1. **Valeurs manquantes** :
#    - Certains temps sont manquants (NULL ou 0)
dfCleaned = df.filter(col("temps_secondes").isNotNull())

countNb = dfCleaned.count()
print(f"Il y a {countNb} lignes désormais !")

# - Certains noms d'athlètes sont vides
dfCleaned = dfCleaned.withColumn(
    "nom",
    F.when(col("nom").isNull() | 
    (F.trim(col("nom")) == ""), "Anonyme")
    .otherwise(col("nom"))
)

# Certaines catégories d'âge sont NULL
dfCleaned = dfCleaned.withColumn(
    "categorie_age",
    F.when(
        (col("categorie_age").isNull()) |
        (F.upper(F.trim(col("categorie_age"))) == "NULL") |
        (F.trim(col("categorie_age")) == ""),
        "Non définie"
    ).otherwise(col("categorie_age"))
)


# 2. **Doublons** :
# - Certaines performances sont dupliquées (même athlète, même épreuve, même date)
doublons = ["nom", "epreuve", "date_competition"]
dfCleaned = dfCleaned.dropDuplicates(subset=doublons)

print(f"Nombre de lignes avant : {df.count()}")
print(f"Nombre de lignes après : {dfCleaned.count()}")



# 3. **Valeurs aberrantes** :
#    - Temps négatifs (erreur de saisie)
dfCleaned = dfCleaned.withColumn(
    "temps_secondes",
    F.when(col("temps_secondes") < 0, abs_spark(col("temps_secondes"))).otherwise(col("temps_secondes"))
)


#    - Temps > 300 secondes (disqualifications non marquées)
dfCleaned = dfCleaned.filter(col("temps_secondes") <= 300)
print(f"nb de lignes : {dfCleaned.count()}")


#    - Âges < 10 ou > 80 (erreurs)
dfCleaned = dfCleaned.filter(col("age").between(11 , 79))
print(f"nb de lignes : {dfCleaned.count()}")


# 4. **Formatage** :
#    - Dates au format "YYYY-MM-DD" ou "DD/MM/YYYY" (inconsistant)
dfCleaned = dfCleaned.withColumn("date_formatee", F.coalesce(
    F.to_date(col("date_competition"), "yyyy-MM-dd"), # Format 1
    F.to_date(col("date_competition"), "dd/MM/yyyy")  # Format 2
))


#    - Noms avec espaces en trop ou casse incohérente
dfCleaned = dfCleaned.withColumn(
    "nom",
    F.regexp_replace(F.trim(F.col("nom")), " +", " ")
)
dfCleaned.show()

#    - Pays avec abréviations différentes (FR/FRA/France)
dfCleaned = dfCleaned.withColumn(
    "pays",
    F.when(col("pays").isin("US", "United States", "USA"), "USA")
     .when(col("pays").isin("FR", "france", "France", "FRA"), "FRA")
     .when(col("pays").isin("RUS", "Russia", "Russie"), "RUS")
     .when(col("pays").isin("JPN", "Japan", "Japon", "JP"), "JPN")
     .when(col("pays").isin("ESP", "Espagne", "ES", "Spain"), "ESP")
     .when(col("pays").isin("ITA", "Italie", "Italy", "IT"), "ITA")
     .when(col("pays").isin("DE", "Germany", "Allemagne", "DEU"), "GER")
     .when(col("pays").isin("BRA", "BR", "Brésil", "Brazil"), "BRA")
     .when(col("pays").isin("RU", "GBR", "GB", "UK", "United Kingdom"), "ENG")
     .when(col("pays").isin("KR", "South Korea", "KOR", "Corée du Sud"), "KOR")
     .otherwise(col("pays"))
)



# ### Exercice 2.1 : Classement par épreuve et compétition
# **Attendu** :
# - Colonnes : athlete_id, nom, epreuve, date_competition, temps_secondes
# - `position` : classement dans l'épreuve (1er, 2ème, 3ème...)
# - `ecart_avec_premier` : différence de temps avec le 1er (en secondes)
# - `est_podium` : booléen indiquant si l'athlète est sur le podium (top 3)
# **Filtrer** : Afficher uniquement le podium de chaque épreuve
windowSpec = Window.partitionBy("competition_id", "epreuve").orderBy("temps_secondes")

dfClassement = dfCleaned.withColumn(
    "position", 
    F.rank().over(windowSpec)
).withColumn(
    "temps_premier", 
    F.first("temps_secondes").over(windowSpec)
).withColumn(
    "ecart_avec_premier", 
    F.round(col("temps_secondes") - col("temps_premier"), 2)
).withColumn(
    "est_podium", 
    col("position") <= 3
)

resultat_podium = dfClassement.filter(col("est_podium")) \
    .select("athlete_id", "nom", "epreuve", "date_formatee", "temps_secondes", "position", "ecart_avec_premier") \
    .orderBy("competition_id", "epreuve", "position")
resultat_podium.show(50)


### Exercice 2.2 : Progression personnelle
# **Attendu** :
# - Pour chaque athlète et chaque type d'épreuve (ex: "100m Libre")
# - `temps_precedent` : temps de la compétition précédente
# - `amelioration_secondes` : temps_precedent - temps_actuel (positif = amélioration)
# - `amelioration_pct` : amélioration en pourcentage
# - `meilleur_temps_perso` : record personnel sur cette épreuve jusqu'à cette date
# - `est_record_perso` : booléen indiquant si c'est un nouveau record
# **Trier** : Par athlète et date chronologique

window_progression = Window.partitionBy("athlete_id", "epreuve", "nage").orderBy("date_formatee")

window_record = Window.partitionBy("athlete_id", "epreuve", "nage").orderBy("date_formatee") \
    .rowsBetween(Window.unboundedPreceding, -1) 

df_progression = dfCleaned.withColumn(
    "temps_precedent", 
    F.lag("temps_secondes").over(window_progression)
).withColumn(
    "amelioration_secondes", 
    F.round(F.col("temps_precedent") - F.col("temps_secondes"), 2)
).withColumn(
    "amelioration_pct", 
    F.round((F.col("amelioration_secondes") / F.col("temps_precedent")) * 100, 2)
).withColumn(
    # Record personnel avant cette course
    "record_avant", 
    F.min("temps_secondes").over(window_record)
).withColumn(
    # C'est un record si le temps actuel est meilleur que le min précédent (ou si c'est la 1ère course)
    "est_record_perso", 
    F.when(F.col("record_avant").isNull(), True) # 1ère course = record
     .when(F.col("temps_secondes") < F.col("record_avant"), True)
     .otherwise(False)
)

df_progression.select(
    "nom", "epreuve", "nage", "date_formatee", "temps_secondes", 
    "temps_precedent", "amelioration_secondes", "est_record_perso"
).orderBy("nom", "epreuve", "date_formatee").show(50)


### Exercice 2.3 : Analyse par catégorie
# **Attendu** :
# - `temps_moyen_categorie` : temps moyen de la catégorie sur cette épreuve (sur toute la saison)
# - `ecart_vs_moyenne` : différence avec la moyenne (négatif = meilleur que la moyenne)
# - `percentile_categorie` : dans quel quartile se situe l'athlète (1-4)
# - `rang_categorie` : classement dans sa catégorie d'âge sur cette épreuve
# - `top_10_pct` : booléen indiquant si dans les 10% meilleurs de sa catégorie
window_stats = Window.partitionBy("categorie_age", "epreuve", "nage")

window_rang = Window.partitionBy("categorie_age", "epreuve", "nage").orderBy("temps_secondes")

df_categories = dfCleaned.withColumn(
    "temps_moyen_categorie", 
    F.round(F.avg("temps_secondes").over(window_stats), 2)
).withColumn(
    "ecart_vs_moyenne", 
    F.round(F.col("temps_secondes") - F.col("temps_moyen_categorie"), 2)
).withColumn(
    "percentile_categorie", 
    F.ntile(4).over(window_rang)
).withColumn(
    "rang_categorie", 
    F.rank().over(window_rang)
).withColumn(
    "top_10_pct", 
    F.percent_rank().over(window_rang) <= 0.1
)

df_categories.select(
    "nom", "categorie_age", "epreuve", "temps_secondes", 
    "temps_moyen_categorie", "ecart_vs_moyenne", "percentile_categorie", "top_10_pct"
).orderBy("categorie_age", "epreuve", "temps_secondes").show(50)


### Exercice 2.4 : Polyvalence des nageurs
# **Attendu** :
# - Par athlète, calculer :
#   - `nb_epreuves_differentes` : nombre d'épreuves distinctes nagées
#   - `nb_styles_differents` : nombre de styles de nage différents
#   - `meilleur_style` : style où l'athlète a le meilleur classement moyen
#   - `rang_moyen_toutes_epreuves` : rang moyen sur toutes ses participations
#   - `est_polyvalent` : booléen (True si >= 3 styles différents)

# **Filtrer** : Athlètes ayant participé à au moins 5 compétitions
df_polyvalence = dfCleaned.groupBy("athlete_id", "nom").agg(
    F.count("competition_id").alias("nb_participations"),
    F.countDistinct("epreuve").alias("nb_epreuves_differentes"),
    F.countDistinct("nage").alias("nb_styles_differents"),
    F.avg("temps_secondes").alias("temps_moyen_global")
)

df_polyvalence = df_polyvalence.withColumn(
    "est_polyvalent", 
    F.col("nb_styles_differents") >= 3
).filter(F.col("nb_participations") >= 5)

window_course = Window.partitionBy("competition_id", "epreuve", "nage").orderBy("temps_secondes")
df_avec_rangs = dfCleaned.withColumn("rang_course", F.rank().over(window_course))

df_style_stats = df_avec_rangs.groupBy("athlete_id", "nage").agg(
    F.avg("rang_course").alias("rang_moyen_style")
)

window_best = Window.partitionBy("athlete_id").orderBy("rang_moyen_style")
df_meilleur_style = df_style_stats.withColumn(
    "best_rank_flag", F.rank().over(window_best)
).filter(F.col("best_rank_flag") == 1).select("athlete_id", "nage", "rang_moyen_style")

resultat_final = df_polyvalence.join(
    df_meilleur_style.withColumnRenamed("nage", "meilleur_style"), 
    "athlete_id"
).withColumnRenamed("rang_moyen_style", "rang_moyen_meilleur_style")

resultat_final.orderBy(F.desc("nb_styles_differents"), "rang_moyen_meilleur_style").show()


### Exercice 2.5 : Tendance de performance
# **Attendu** :
# - Pour chaque athlète sur son épreuve favorite (celle qu'il nage le plus)
# - `moyenne_mobile_3comp` : moyenne des temps sur les 3 dernières compétitions
# - `tendance` : "Amélioration", "Stable" ou "Dégradation"
#   - Amélioration : temps actuel < moyenne mobile
#   - Dégradation : temps actuel > moyenne mobile + 1 seconde
#   - Stable : entre les deux
# - `nb_competitions` : nombre de compétitions de l'athlète sur cette épreuve
df_counts = dfCleaned.groupBy("athlete_id", "epreuve", "nage").agg(F.count("*").alias("nb_competitions"))

window_fav = Window.partitionBy("athlete_id").orderBy(F.desc("nb_competitions"), F.desc("epreuve"))
df_favorite = df_counts.withColumn("rang_fav", F.row_number().over(window_fav)) \
    .filter(col("rang_fav") == 1) \
    .drop("rang_fav")


df_fav_data = dfCleaned.join(df_favorite.select("athlete_id", "epreuve", "nage", "nb_competitions"), 
                             ["athlete_id", "epreuve", "nage"])

window_mobile = Window.partitionBy("athlete_id", "epreuve", "nage") \
    .orderBy("date_formatee") \
    .rowsBetween(-2, 0)

df_tendance = df_fav_data.withColumn(
    "moyenne_mobile_3comp", 
    F.round(F.avg("temps_secondes").over(window_mobile), 2)
).withColumn(
    "tendance",
    F.when(col("temps_secondes") < col("moyenne_mobile_3comp"), "Amélioration")
     .when(col("temps_secondes") > (col("moyenne_mobile_3comp") + 1), "Dégradation")
     .otherwise("Stable")
)

df_tendance.select(
    "nom", "epreuve", "nage", "date_formatee", "temps_secondes", 
    "moyenne_mobile_3comp", "tendance", "nb_competitions"
).orderBy("nom", "date_formatee").show(50)


# ### Exercice 2.6 : Performance relative par pays
# **Attendu** :
# - `meilleur_temps_pays` : meilleur temps du pays sur cette épreuve
# - `temps_moyen_pays` : temps moyen du pays sur cette épreuve
# - `rang_dans_pays` : classement de l'athlète parmi ses compatriotes
# - `ecart_vs_meilleur_pays` : différence avec le meilleur de son pays
# - `est_meilleur_pays` : booléen (meilleur temps de son pays sur cette épreuve)
window_pays_stats = Window.partitionBy("pays", "epreuve", "nage")

window_pays_rang = Window.partitionBy("pays", "epreuve", "nage").orderBy("temps_secondes")

df_pays_performance = dfCleaned.withColumn(
    "meilleur_temps_pays", 
    F.min("temps_secondes").over(window_pays_stats)
).withColumn(
    "temps_moyen_pays", 
    F.round(F.avg("temps_secondes").over(window_pays_stats), 2)
).withColumn(
    "rang_dans_pays", 
    F.rank().over(window_pays_rang)
).withColumn(
    "ecart_vs_meilleur_pays", 
    F.round(F.col("temps_secondes") - F.col("meilleur_temps_pays"), 2)
).withColumn(
    "est_meilleur_pays", 
    F.col("temps_secondes") == F.col("meilleur_temps_pays")
)

df_pays_performance.select(
    "nom", "pays", "epreuve", "nage", "temps_secondes", 
    "meilleur_temps_pays", "rang_dans_pays", "est_meilleur_pays"
).orderBy("pays", "epreuve", "nage", "rang_dans_pays").show(50)



# # Correction
# from pyspark.sql import SparkSession
# from pyspark.sql.functions import *
# from pyspark.sql.types import StructField, StructType, StringType
# from pyspark.sql.window import Window

# spark = SparkSession.builder \
#     .appName("tp03") \
#     .master("spark://spark-master:7077") \
#     .getOrCreate()

# spark.sparkContext.setLogLevel("ERROR")

# df = spark.read.csv("/data/resultats_natation.csv", header=True, inferSchema=True)

# # Partie 1: Nettoyage des données
# df_clean = df.filter(
#     (col("temps_secondes").isNotNull()) & 
#     (col("temps_secondes") > 0) & 
#     (col("temps_secondes") <= 300) &
#     (col("nom").isNotNull()) & 
#     (col("nom") != "") &
#     (col("age") >= 10) & 
#     (col("age") <= 80) &
#     (col("categorie_age").isNotNull())
# )

# df_clean = df_clean.withColumn("nom", trim(initcap(col("nom"))))

# df_clean = df_clean.withColumn(
#     "pays",
#     when(regexp_extract(col("pays"), "^(FR|FRA)$", 0) != "", "France")
#     .when(regexp_extract(col("pays"), "^(US|USA)$", 0) != "", "United States")
#     .when(regexp_extract(col("pays"), "^(GB|GBR|UK)$", 0) != "", "United Kingdom")
#     .when(regexp_extract(col("pays"), "^(DE|DEU|GER)$", 0) != "", "Germany")
#     .when(regexp_extract(col("pays"), "^(ES|ESP)$", 0) != "", "Spain")
#     .when(regexp_extract(col("pays"), "^(IT|ITA)$", 0) != "", "Italy")
#     .when(regexp_extract(col("pays"), "^(JP|JPN)$", 0) != "", "Japan")
#     .when(regexp_extract(col("pays"), "^(CN|CHN)$", 0) != "", "China")
#     .when(regexp_extract(col("pays"), "^(AU|AUS)$", 0) != "", "Australia")
#     .when(regexp_extract(col("pays"), "^(CA|CAN)$", 0) != "", "Canada")
#     .when(regexp_extract(col("pays"), "^(BR|BRA)$", 0) != "", "Brazil")
#     .when(regexp_extract(col("pays"), "^(RU|RUS)$", 0) != "", "Russia")
#     .otherwise(col("pays"))
# )

# df_clean = df_clean.withColumn(
#     "date_competition",
#     when(col("date_competition").contains("/"), 
#          to_date(col("date_competition"), "dd/MM/yyyy"))
#     .otherwise(to_date(col("date_competition"), "yyyy-MM-dd"))
# )

# df_clean = df_clean.dropDuplicates(["athlete_id", "epreuve", "nage", "date_competition"])

# # Exercice 2.1: Classement par épreuve et compétition
# w_classement = Window.partitionBy("competition_id", "epreuve", "nage").orderBy("temps_secondes")

# df_classement = df_clean.withColumn("position", row_number().over(w_classement))
# df_classement = df_classement.withColumn(
#     "ecart_avec_premier",
#     col("temps_secondes") - first("temps_secondes").over(w_classement)
# )
# df_classement = df_classement.withColumn("est_podium", col("position") <= 3)

# podium = df_classement.filter(col("est_podium")).select(
#     "athlete_id", "nom", "epreuve", "date_competition", "temps_secondes", 
#     "position", "ecart_avec_premier", "est_podium"
# )

# # Exercice 2.2: Progression personnelle
# w_progression = Window.partitionBy("athlete_id", "epreuve", "nage").orderBy("date_competition")

# df_progression = df_clean.withColumn("temps_precedent", lag("temps_secondes").over(w_progression))
# df_progression = df_progression.withColumn(
#     "amelioration_secondes",
#     col("temps_precedent") - col("temps_secondes")
# )
# df_progression = df_progression.withColumn(
#     "amelioration_pct",
#     (col("amelioration_secondes") / col("temps_precedent")) * 100
# )
# df_progression = df_progression.withColumn(
#     "meilleur_temps_perso",
#     min("temps_secondes").over(
#         Window.partitionBy("athlete_id", "epreuve", "nage")
#         .orderBy("date_competition")
#         .rowsBetween(Window.unboundedPreceding, Window.currentRow)
#     )
# )
# df_progression = df_progression.withColumn(
#     "est_record_perso",
#     col("temps_secondes") == col("meilleur_temps_perso")
# )

# # Exercice 2.3: Analyse par catégorie
# w_categorie = Window.partitionBy("categorie_age", "epreuve", "nage")

# df_categorie = df_clean.withColumn(
#     "temps_moyen_categorie",
#     avg("temps_secondes").over(w_categorie)
# )
# df_categorie = df_categorie.withColumn(
#     "ecart_vs_moyenne",
#     col("temps_secondes") - col("temps_moyen_categorie")
# )
# df_categorie = df_categorie.withColumn(
#     "rang_categorie",
#     row_number().over(w_categorie.orderBy("temps_secondes"))
# )
# df_categorie = df_categorie.withColumn(
#     "percentile_categorie",
#     ntile(4).over(w_categorie.orderBy("temps_secondes"))
# )

# total_par_categorie = df_clean.groupBy("categorie_age", "epreuve", "nage").count().withColumnRenamed("count", "total_categorie")
# df_categorie = df_categorie.join(total_par_categorie, ["categorie_age", "epreuve", "nage"])
# df_categorie = df_categorie.withColumn(
#     "top_10_pct",
#     col("rang_categorie") <= (col("total_categorie") * 0.1)
# )

# # Exercice 2.4: Polyvalence des nageurs
# w_athlete = Window.partitionBy("athlete_id")

# df_polyvalence = df_clean.groupBy("athlete_id", "nom").agg(
#     countDistinct(concat(col("epreuve"), col("nage"))).alias("nb_epreuves_differentes"),
#     countDistinct("nage").alias("nb_styles_differents"),
#     count("*").alias("nb_competitions_total")
# )

# df_rangs = df_clean.withColumn(
#     "rang",
#     row_number().over(Window.partitionBy("competition_id", "epreuve", "nage").orderBy("temps_secondes"))
# )
# df_rangs_style = df_rangs.groupBy("athlete_id", "nage").agg(
#     avg("rang").alias("rang_moyen_style")
# )

# w_meilleur_style = Window.partitionBy("athlete_id").orderBy("rang_moyen_style")
# df_rangs_style = df_rangs_style.withColumn(
#     "rang_style",
#     row_number().over(w_meilleur_style)
# )
# meilleur_style = df_rangs_style.filter(col("rang_style") == 1).select(
#     "athlete_id",
#     col("nage").alias("meilleur_style")
# )

# df_rangs_global = df_rangs.groupBy("athlete_id").agg(
#     avg("rang").alias("rang_moyen_toutes_epreuves")
# )

# df_polyvalence = df_polyvalence.join(meilleur_style, "athlete_id", "left")
# df_polyvalence = df_polyvalence.join(df_rangs_global, "athlete_id", "left")
# df_polyvalence = df_polyvalence.withColumn(
#     "est_polyvalent",
#     col("nb_styles_differents") >= 3
# )
# df_polyvalence = df_polyvalence.filter(col("nb_competitions_total") >= 5)

# # Exercice 2.5: Tendance de performance
# epreuve_favorite = df_clean.groupBy("athlete_id", "epreuve", "nage").count().withColumnRenamed("count", "nb_competitions")

# w_favorite = Window.partitionBy("athlete_id").orderBy(desc("nb_competitions"))
# epreuve_favorite = epreuve_favorite.withColumn("rang", row_number().over(w_favorite))
# epreuve_favorite = epreuve_favorite.filter(col("rang") == 1).select("athlete_id", "epreuve", "nage", "nb_competitions")

# df_tendance = df_clean.join(
#     epreuve_favorite.select("athlete_id", col("epreuve").alias("epreuve_fav"), col("nage").alias("nage_fav")),
#     "athlete_id"
# )
# df_tendance = df_tendance.filter(
#     (col("epreuve") == col("epreuve_fav")) & (col("nage") == col("nage_fav"))
# )

# w_mobile = Window.partitionBy("athlete_id").orderBy("date_competition").rowsBetween(-3, -1)
# df_tendance = df_tendance.withColumn(
#     "moyenne_mobile_3comp",
#     avg("temps_secondes").over(w_mobile)
# )
# df_tendance = df_tendance.withColumn(
#     "tendance",
#     when(col("temps_secondes") < col("moyenne_mobile_3comp"), "Amélioration")
#     .when(col("temps_secondes") > col("moyenne_mobile_3comp") + 1, "Dégradation")
#     .otherwise("Stable")
# )
# df_tendance = df_tendance.join(epreuve_favorite.select("athlete_id", "nb_competitions"), "athlete_id")

# # Exercice 2.6: Performance relative par pays
# w_pays = Window.partitionBy("pays", "epreuve", "nage")

# df_pays = df_clean.withColumn(
#     "meilleur_temps_pays",
#     min("temps_secondes").over(w_pays)
# )
# df_pays = df_pays.withColumn(
#     "temps_moyen_pays",
#     avg("temps_secondes").over(w_pays)
# )
# df_pays = df_pays.withColumn(
#     "rang_dans_pays",
#     row_number().over(w_pays.orderBy("temps_secondes"))
# )
# df_pays = df_pays.withColumn(
#     "ecart_vs_meilleur_pays",
#     col("temps_secondes") - col("meilleur_temps_pays")
# )
# df_pays = df_pays.withColumn(
#     "est_meilleur_pays",
#     col("temps_secondes") == col("meilleur_temps_pays")
# )

# podium.show()
# df_progression.show()
# df_categorie.show()
# df_polyvalence.show()
# df_tendance.show()
# df_pays.show()