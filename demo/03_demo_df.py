from pyspark.sql import SparkSession
from pyspark.sql.functions import col, lit, avg, min, max
from datetime import datetime

#Créer la session spark
spark = SparkSession.builder.master("local").appName("demo-df").getOrCreate()

df = spark.read \
    .option("header", "true") \
    .option("inferSchema", "true") \
    .option("sep", ",")\
    .csv("./data/friends-with-header.csv")
df.show()
# inferSchema pour la détection automatique des types


#select
df.select("name").show()
df.select("name", "age").show()

# Filter
df.filter((col("age") > 35) & (col("friendsNumber") > 300)).show()
# ou on peut enchaîner les filter
df.filter(col("age") > 35).filter(col("friendsNumber") > 300).show()

listePrenoms = ["Arthur", "Ben", "Will"]
df.filter(col("name").isin(listePrenoms)).sort("name").show()

# Ajouter une colonne
dfwithBithYear = df.withColumn("BirthYear", lit(datetime.now().year) - col("age"))
dfwithBithYear.show()

# agrégations
dfAge = df.select(
    min("age").alias("age_min"),
    max("age").alias("age_max"),
    avg("age").alias("age_avg")
).collect()
print(dfAge)

# Enregistrement comme vue temporaire pour utiliser SQL
df.createOrReplaceTempView("personnes")
spark.sql("SELECT * FROM personnes").show()