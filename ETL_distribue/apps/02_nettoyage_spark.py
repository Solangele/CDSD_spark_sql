from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.functions import udf
from pyspark.sql.types import TimestampType
from datetime import datetime



spark = SparkSession.builder \
    .appName("Analyse_Qualite_Air") \
    .config("spark.hadoop.fs.file.impl", "org.apache.hadoop.fs.RawLocalFileSystem") \
    .config("spark.hadoop.mapreduce.fileoutputcommitter.marksuccessfuljobs", "false") \
    .config("spark.hadoop.mapreduce.fileoutputcommitter.factory.scheme.file", "org.apache.hadoop.mapreduce.lib.output.FileOutputCommitter") \
    .getOrCreate()


dfAirQuality = spark.read\
    .option("header", "true")\
    .option("inferSchema", "True")\
    .option("sep", ",")\
    .csv("/data/air_quality_raw.csv")


def parse_timestamps_secure(date_str):
    if date_str is None:
        return None
    
    # On définit l'ordre de priorité (ex: tester ISO d'abord, puis FR)
    # Note : Si tu as du US et du FR mélangés, le format qui arrive en premier dans la liste gagnera l'ambiguïté.
    formats = [
        "%Y-%m-%d %H:%M:%S",
        "%Y-%m-%dT%H:%M:%S",
        "%d/%m/%Y %H:%M",      # On privilégie le FR sur le US pour le 01/06
        "%m/%d/%Y %H:%M:%S"
    ]
    
    for fmt in formats:
        try:
            return datetime.strptime(date_str, fmt)
        except ValueError:
            continue
    return None
    

parse_date_udf = udf(parse_timestamps_secure, TimestampType())

df_cleaned = dfAirQuality.withColumn(
    "timestamp_clean", parse_date_udf(F.col("timestamp"))
)
df_cleaned.select("timestamp", "timestamp_clean").show(10, truncate=False)


# Convertir les valeurs avec virgule décimale en float
df_cleaned = df_cleaned.withColumn(
    "value_clean", F.regexp_replace(
        F.col("value"), ",", ".").cast("float")
)
df_cleaned.select("timestamp", "timestamp_clean", "value_clean").show(10, truncate=False)
df_cleaned.printSchema()
# root
#  |-- station_id: string (nullable = true)
#  |-- timestamp: string (nullable = true)
#  |-- pollutant: string (nullable = true)
#  |-- value: string (nullable = true)
#  |-- unit: string (nullable = true)
#  |-- timestamp_clean: timestamp (nullable = true)
#  |-- value_clean: float (nullable = true)


# Supprimer les valeurs négatives et les outliers (>1000 ug/m3)
nb_lines = df_cleaned.count()
print(f"Il y a {nb_lines} lignes avant suppression de valeurs négatives et outliers !")


df_cleaned = df_cleaned.filter(
    (F.col("value_clean") >= 0) & (F.col("value_clean") <= 1000)
    )

nb_lines_after = df_cleaned.count()
print(f"Nous avons désormais {nb_lines_after} lignes !")
print(f"Il y a eu une suppression de {nb_lines - nb_lines_after} lignes !")


# Dédupliquer sur `(station_id, timestamp, pollutant)
print(f"Lignes avant déduplication : {df_cleaned.count()}")
df_cleaned = df_cleaned.dropDuplicates(["station_id", "timestamp", "pollutant"])
print(f"Lignes après déduplication : {df_cleaned.count()}")


# Calculer les moyennes horaires par station et polluant.
df_avg = df_cleaned.groupBy(
    "station_id", 
    "pollutant", 
    F.date_trunc("hour", "timestamp_clean").alias("heure")
).agg(
    F.round(F.mean("value_clean"), 2).alias("moyenne_horaire")
).orderBy("heure")

df_avg.show()

# Sauvegarder en Parquet partitionné par `date`.
# Fichiers Parquet dans `output/air_quality_clean/`

df_final = df_avg.withColumn("date", F.to_date("heure"))

# Sauvegarde en Parquet

# Sauvegarde au format Parquet
df_final.write.mode("overwrite") \
    .partitionBy("date") \
    .parquet("/data/output/air_quality_clean")

print("Succès ! Les fichiers Parquet ont été générés dans le dossier output.")