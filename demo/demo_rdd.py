from pyspark.sql import SparkSession

#Créer la session spark
spark = SparkSession.builder.master("local").appName("demo-rdd").getOrCreate()

#récupérer le SparkContext
sc = spark.sparkContext

#Création d'un RDD
firstRDD = sc.parallelize([1, 2, 3])

#print(firstRDD)

#transformer le premier RDD
secondRDD = firstRDD.map(lambda e: e * 5)

#action pour collecter les résultats
result = secondRDD.collect()
print(result)

