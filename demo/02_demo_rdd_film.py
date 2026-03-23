from pyspark.sql import SparkSession

#Créer la session spark
spark = SparkSession.builder.master("local").appName("demo-rdd").getOrCreate()

#récupérer le SparkContext
sc = spark.sparkContext

#Lecture du fichier film.data
rddFilm = sc.textFile("./data/film.data")

# Extraction de la valeur qui nous intéresse (3ème colonne)
rddNotes = rddFilm.map(lambda line: line.split("\t")[2])

# compter le nombre d'éléments par valeur
result = rddNotes.countByValue()

# Affichage du résultat
for key, value in result.items():
    print(f"{key} = {value}")