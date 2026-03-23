from pyspark.sql import SparkSession

#Créer la session spark
spark = SparkSession.builder.master("local").appName("demo-rdd").getOrCreate()

#récupérer le SparkContext
sc = spark.sparkContext

rddAchats = sc.textFile("./data/achats_clients.csv")

header = rddAchats.first()
rddData = rddAchats.filter(lambda line: line != header)

rddMontant = rddData.map(lambda line: (line.split(",")[0], float(line.split(",")[2])))

rddTotal = rddMontant.reduceByKey(lambda a, b: a + b)

for client, total in rddTotal.collect():
    print(f"Client {client} a dépensé au total : {total:.2f} €")



# Correction 
# from pyspark.sql import SparkSession

# # Créer la session Spark
# spark = SparkSession.builder.master("local").appName("exercice01").getOrCreate()

# # Récupérer le SparkContext
# sc = spark.sparkContext

# rddAchats = sc.textFile("./data/achats_clients.csv")

# firstline = rddAchats.first()

# rdd = rddAchats.filter(lambda ligne: ligne != firstline)


# def extract_client_montant(line):
#   fields = line.split(",")
#   return fields[0], float(fields[2])

# rddClients = rdd.map(extract_client_montant)

# montantClients = rddClients.reduceByKey(lambda a, b: a + b)
# result = montantClients.collect()

# for idClient, montant in result:
#   print(f"Client n°{idClient} | montant : {montant} €")