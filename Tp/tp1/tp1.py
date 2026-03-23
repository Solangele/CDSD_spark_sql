from pyspark.sql import SparkSession
from pyspark.sql.functions import col, avg, round, count, min, max, monotonically_increasing_id, udf
from pyspark.sql.types import StringType, FloatType


# session spark
spark = SparkSession.builder.master("local").appName("tp1_df").getOrCreate()

dfStudents = spark.read \
    .option("header", "true") \
    .option("inferSchema", "true") \
    .option("sep", ",")\
    .csv("./data/StudentsPerformance.csv")


# Niveau 1 : Manipulation de Base des DataFrames
# Exercice 1.1 - Exploration
# 1: Afficher le schéma
dfStudents.printSchema()
# root
#  |-- gender: string (nullable = true)
#  |-- race/ethnicity: string (nullable = true)
#  |-- parental level of education: string (nullable = true)
#  |-- lunch: string (nullable = true)
#  |-- test preparation course: string (nullable = true)
#  |-- math score: integer (nullable = true)
#  |-- reading score: integer (nullable = true)
#  |-- writing score: integer (nullable = true)


# 2: Compter le nombre d'étudiants
nbStudents = dfStudents.count()
print(f"Nombre total d'étudiants : {nbStudents}")

# 3: Afficher les 10 premières lignes
dfStudents.show(10)

# 4: Afficher les statistiques descriptives (describe)
dfStudents.describe().show()

# Exercice 1.2 - Sélections et Filtres
#  1: Sélectionner uniquement gender et les 3 scores
dfStudents.select("gender", "math score", "reading score", "writing score").show()

#  2: Filtrer les étudiants qui ont > 90 en maths
dfStudents.filter(col("math score") > 90).show()

#  3: Filtrer les étudiants avec lunch = "free/reduced"
dfStudents.filter(col("lunch") == "free/reduced").show()

#  4: Compter combien d'étudiants ont complété le prep course
dfCompleted = dfStudents.filter(col("test preparation course") == "completed").count()
print(f"Le nombre d'étudiant à avoir complété le teste de préparation à la course est : {dfCompleted}")

#  5: Trouver les 10 meilleurs scores en lecture
dfStudents.orderBy(col("reading score").desc()).show(10)


# Exercice 1.3 - Agrégations
# 1: Calculer la moyenne de chaque matière
dfAvg = dfStudents.select(
    avg("math score").alias("Moyenne mathématique"),
    avg("reading score").alias("Moyenne lecture"),
    avg("writing score").alias("Moyenne écriture")
).show()

# 2: Compter le nombre d'étudiants par genre
dfGender = dfStudents.groupBy("gender").agg(
    count("gender").alias("nb_etudiants")
)
dfGender.show() 


# 3: Calculer la moyenne des scores par genre
dfAvgByGender = dfStudents.groupBy("gender").agg(
    avg("math score").alias("moyenne mathématique par genre"),
    avg("reading score").alias("moyenne lecture par genre"),
    avg("writing score").alias("moyenne écriture par genre")
).show()

# 4: Trouver le score max et min en maths
dfMath = dfStudents.select(
    min("math score").alias("Note max math"),
    max("math score").alias("Note min math")
).show()

# 5: Calculer la moyenne par groupe ethnique (race/ethnicity)
dfAvgByEthni = dfStudents.groupBy("race/ethnicity").agg(
    avg("math score").alias("moyenne mathématique par genre"),
    avg("reading score").alias("moyenne lecture par genre"),
    avg("writing score").alias("moyenne écriture par genre")
).orderBy("race/ethnicity").show()


grades_ref = spark.createDataFrame([
    ("A", 90, 100),
    ("B", 80, 89),
    ("C", 70, 79),
    ("D", 60, 69),
    ("E", 0, 59)
], ["grade", "min_score", "max_score"])
grades_ref.show()


departments = spark.createDataFrame([
    ("group A", "Sciences"),
    ("group B", "Arts"),
    ("group C", "Commerce"),
    ("group D", "Ingénierie"),
    ("group E", "Médecine")
], ["ethnicity", "department"])
departments.show()

### Exercice 2.1 - Jointure simple
# 1: Joindre students avec departments
# Sur la colonne race/ethnicity = ethnicity
# Afficher : gender, ethnicity, department, math score
dfjoin = dfStudents.join(departments, dfStudents["race/ethnicity"] == departments["ethnicity"], "inner").select("gender", "ethnicity", "department", "math score")
dfjoin.show()

# 2: Compter le nombre d'étudiants par département
dfStudByDep = dfStudents.join(departments, dfStudents["race/ethnicity"] == departments["ethnicity"], "inner").groupBy("department").count()
dfStudByDep.show()


# # 3: Calculer la moyenne des scores par département
dfAvgByDep = dfStudents.join(departments, dfStudents["race/ethnicity"] == departments["ethnicity"], "inner").groupBy("department").agg(
    round(avg("math score"), 2).alias("avg_math"),
    round(avg("reading score"), 2).alias("avg_reading"),
    round(avg("writing score"), 2).alias("avg_writing"))

dfFinal = dfAvgByDep.withColumn(
    "moyenne_des_moyennes",
    round((col("avg_math") + col("avg_reading") + col("avg_writing")) / 3, 2)
)

dfFinal.select("department", "moyenne_des_moyennes").show()


# Exercice 2.2 - Transformation et jointure
# 1: Créer un DataFrame avec student_id et score moyen
# Calculer la moyenne des 3 matières pour chaque étudiant
# Ajouter un student_id
students_with_id = dfStudents.withColumn("student_id", monotonically_increasing_id())

studentsIdAvg = dfStudents \
    .withColumn("student_id", monotonically_increasing_id()) \
    .withColumn("average_score", 
        round((col("math score") + col("reading score") + col("writing score")) / 3, 2)
    )
studentsIdAvg.select("student_id", "average_score").show()


#  2: "Joindre" ce DataFrame avec la table grades_ref
# pour attribuer un grade à chaque étudiant
# Astuce : utiliser une condition de jointure avec between
# Exemple : (avg_score >= min_score) & (avg_score <= max_score)
dfComplet = students_with_id.withColumn("average_score", (col("math score") + col("reading score") + col("writing score")) / 3)

dfTotal = dfComplet.join(grades_ref, (col("average_score").between(col("min_score"), col("max_score"))), "inner")

dfTotal.select("student_id", "math score", "reading score", "writing score", "average_score", "grade").show()

#  3: Compter combien d'étudiants ont chaque grade (A, B, C, D, F)
dfGradeCount = dfTotal.groupBy("grade").count().orderBy("grade")
dfGradeCount.show()

### Exercice 2.3 - Analyse croisée
# 1: Joindre students avec departments
# Calculer la moyenne par département ET par genre
dfAvgStudDep = dfStudents.join(departments, dfStudents["race/ethnicity"] == departments["ethnicity"], "inner").groupBy("department", "gender").agg(
    round(avg("math score"), 2).alias("avg_math"),
    round(avg("reading score"), 2).alias("avg_reading"),
    round(avg("writing score"), 2).alias("avg_writing"))\
    .orderBy("department", "gender")
dfAvgStudDep.show()

# 2: Identifier le département avec les meilleurs résultats
dfBestDep = dfStudents.join(departments, dfStudents["race/ethnicity"] == departments["ethnicity"])\
    .groupBy("department")\
        .agg(round((avg("math score") + avg("reading score") + avg("writing score")) / 3, 2).alias("moyenne_generale")).orderBy(col("moyenne_generale").desc())
dfBestDep.show()

# 3: Analyser l'impact du prep course par département
# Comparer moyenne avec/sans prep course pour chaque département
dfPrepCourse = dfStudents.join(departments, dfStudents["race/ethnicity"] == departments["ethnicity"])\
    .groupBy("department", "test preparation course")\
        .agg (round((avg("math score") + avg("reading score") + avg("writing score")) / 3, 2).alias("moyenne_generale"))\
        .orderBy("department", "test preparation course")
dfPrepCourse.show()


# Niveau 3 : UDF
### Exercice 3.1 - UDF simple
# 1: Créer une UDF pour convertir un score en grade
# A: 90-100, B: 80-89, C: 70-79, D: 60-69, E: 0-59
def grade_for_score(score):
    if score is None: return None
    if score >= 90:
        return "A"
    elif score >= 80:
        return "B"
    elif score >= 70:
        return "C"
    elif score >= 60:
        return "D"
    else:
        return "E" 

gradeForScore = udf(grade_for_score, StringType())

# 2: Appliquer cette UDF aux 3 matières
# Créer 3 nouvelles colonnes : math_grade, reading_grade, writing_grade
dfStudWithUdf = dfStudents\
    .withColumn("math_grade", gradeForScore(col("math score")))\
    .withColumn("reading_grade", gradeForScore(col("reading score")))\
    .withColumn("writing_grade", gradeForScore(col("writing score")))

# # dfStudWithUdf.show()

# # 3: Compter la distribution des grades en maths
dfMathDistribution = dfStudWithUdf.groupBy("math_grade") \
    .count() \
    .orderBy("math_grade")
dfMathDistribution.show()


### Exercice 3.2 - UDF avec plusieurs paramètres
# 1: Créer une UDF pour calculer la moyenne pondérée
# Math: 40%, Reading: 30%, Writing: 30%
def weighted_avg(math, reading, writing):
    return (math * 0.4) + (reading * 0.3) + (writing * 0.3)

weighted_avg_udf = udf(weighted_avg, FloatType())

dfWeighted = dfStudents\
    .withColumn("weighted_score", weighted_avg_udf(col("math score"), col("reading score"), col("writing score")))

dfWeighted.select("math score", "reading score", "writing score", "weighted_score").show(5)

# 2: Combiner avec la UDF de grade pour obtenir le grade final
# On part du DataFrame qui contient déjà le score pondéré
dfFinalWithGrades = dfWeighted.withColumn(
    "final_grade", 
    gradeForScore(col("weighted_score"))
)

# On affiche les colonnes importantes pour vérifier la logique
dfFinalWithGrades.select(
    "math score", 
    "reading score", 
    "writing score", 
    "weighted_score", 
    "final_grade"
).show(10)


### Exercice 3.3 - UDF avec logique conditionnelle
# 1: Créer une UDF pour catégoriser la performance
# "Excellent" : moyenne >= 85
# "Très bien" : moyenne >= 75
# "Bien" : moyenne >= 65
# "Passable" : moyenne >= 50
# "Insuffisant" : moyenne < 50
def perf (avg) :
    if avg >= 85 :
        return "Excellent"
    elif avg >= 75 : 
        return "Très bien"
    elif avg >= 65 :
        return "Bien"
    elif avg >= 50 :
        return "Passable"
    else : 
        return "Insuffisant"
    
PerfUdf = udf(perf, StringType())

dfFinalPerf = dfFinalWithGrades\
    .withColumn("performance_level", PerfUdf(col("weighted_score")))

# 2: Appliquer cette UDF et compter les étudiants par catégorie
dfCountPerf = dfFinalPerf.groupBy("performance_level").count()
dfCountPerf.show()

