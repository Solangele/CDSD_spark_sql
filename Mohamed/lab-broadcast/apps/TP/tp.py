from pyspark.accumulators import AccumulatorParam
from pyspark.sql import SparkSession
from pyspark.sql.functions import udf, col, broadcast
from pyspark.sql.types import StringType
import time
import random

spark = SparkSession.builder \
    .appName("BroadcastComparison") \
    .master("spark://spark-master:7077") \
    .getOrCreate()


# 1.1 Charger les deux fichiers CSV dans des DataFrames
dfAchats = spark.read \
    .option("header", "true") \
    .option("inferSchema", "true") \
    .csv("/apps/TP/achats.csv")


dfClients = spark.read \
    .option("header", "true") \
    .option("inferSchema", "true") \
    .csv("/apps/TP/clients.csv")


# # 1.2 Afficher le schéma et les premières lignes de chaque DataFrame
# dfAchats.printSchema()
# #  |-- id_client: string (nullable = true)
# #  |-- id_article: string (nullable = true)
# #  |-- montant: string (nullable = true)
# dfAchats.show(10)

# dfClients.printSchema()
# #  |-- client_id: integer (nullable = true)
# #  |-- nom: string (nullable = true)
# #  |-- prenom: string (nullable = true)
# #  |-- email: string (nullable = true)
# #  |-- phone: string (nullable = true)
# #  |-- city: string (nullable = true)
# #  |-- country: string (nullable = true)
# #  |-- signup_date: date (nullable = true)
# #  |-- segment: string (nullable = true)
# #  |-- is_vip: boolean (nullable = true)
# #  |-- birthdate: date (nullable = true)
# dfClients.show(10)

# # 1.3 Compter le nombre de lignes dans chaque fichier
# nbAchats = dfAchats.count()
# nbClients = dfClients.count()
# print(f"Le nombre d'achat est de {nbAchats} et le nombre de clients est de {nbClients}")
# # Le nombre d'achat est de 34 et le nombre de clients est de 10000


# 2.1 Créer un dictionnaire Python avec les taux de TVA par pays
dictTva = {
    "France" : "20%",
    "Belgique" : "21%",
    "Suisse" : "7.7%",
    "Luxembourg" : "17%",
    "Canada" : "5%",
    "Maroc" : "20%"
}

# 2.2 Broadcaster ce dictionnaire vers tous les workers
broadcastTva = spark.sparkContext.broadcast(dictTva)

# 2.3 Créer une UDF qui utilise la broadcast variable pour récupérer le taux
def recuperer_tva(pays):
    dictionnaire = broadcastTva.value
    return dictionnaire.get(pays, "0%")

tva_udf = udf(recuperer_tva, StringType())

# 2.4 Ajouter une colonne "taux_tva" au DataFrame clients
dfClientsAvecTva = dfClients.withColumn("Taux_TVA", tva_udf(dfClients["country"]))

# # 2.5 Afficher les clients avec leur taux de TVA
# dfClientsAvecTva.show(20)


# 3.1 Créer un dictionnaire {id_client: (nom, prenom, segment)} depuis le DataFrame clients
#     ATTENTION : Les id_client dans achats.csv sont au format "C001", "C002", etc.
#                 Les client_id dans clients.csv sont des entiers (1, 2, 3, etc.)
#                 Il faut faire la correspondance !
liste_clients = dfClients.select("client_id", "nom", "prenom", "segment").collect()

dictClientsInfo = {
    f"C{row['client_id']:03d}": (row['nom'], row['prenom'], row['segment']) 
    for row in liste_clients
}
# print(f"Exemple de correspondance : {list(dictClientsInfo.items())[0]}")

# 3.2 Broadcaster ce dictionnaire
broadcastClients = spark.sparkContext.broadcast(dictClientsInfo)


# 3.3 Enrichir le DataFrame achats avec les informations clients via la broadcast variable
def obtenir_info_client(id_client, index):
    clients_dict = broadcastClients.value
    if id_client in clients_dict:
        return clients_dict[id_client][index]
    return "Inconnu"

udf_nom = udf(lambda id: obtenir_info_client(id, 0), StringType())
udf_prenom = udf(lambda id: obtenir_info_client(id, 1), StringType())
udf_segment = udf(lambda id: obtenir_info_client(id, 2), StringType())

dfAchatsWithClients = dfAchats \
    .withColumn("nom_client", udf_nom(col("id_client"))) \
    .withColumn("prenom_client", udf_prenom(col("id_client"))) \
    .withColumn("segment_client", udf_segment(col("id_client")))

# dfAchatsWithClients.show(10)


# 3.4 Comparer le temps d'exécution avec une jointure classique
# --- MÉTHODE 1 : Jointure Classique (Shuffle Join) ---
start_time = time.time()

spark.conf.set("spark.sql.autoBroadcastJoinThreshold", -1)

df_jointure_classique = dfAchats.join(dfClients, dfAchats.id_client == dfClients.client_id)

df_jointure_classique.count()

end_time = time.time()
print(f"Temps - Jointure Classique : {end_time - start_time:.4f} secondes")
# Temps - Jointure Classique : 2.4027 secondes


# --- MÉTHODE 2 : Jointure Optimisée (Broadcast Join) ---
start_time = time.time()

df_jointure_broadcast = dfAchats.join(broadcast(dfClients), dfAchats.id_client == dfClients.client_id)
df_jointure_broadcast.count()

end_time = time.time()
print(f"Temps - Jointure Broadcast : {end_time - start_time:.4f} secondes")
# Temps - Jointure Broadcast : 0.5138 secondes



# Le fichier achats.csv contient des données invalides. On veut les compter
# PENDANT le traitement, sans job supplémentaire.

# 4.1 Créer les accumulators suivants :
#     - montants_valides : nombre de montants valides
#     - montants_invalides : nombre de montants non numériques
#     - montants_negatifs : nombre de montants négatifs
#     - montants_vides : nombre de montants vides
#     - clients_inconnus : nombre de clients non trouvés dans le référentiel

# 4.2 Créer une fonction de parsing qui :
#     - Parse le montant (gère les erreurs)
#     - Vérifie si le client existe
#     - Incrémente les bons accumulators
#     - Retourne None si invalide, sinon retourne la ligne enrichie

# 4.3 Appliquer cette fonction et afficher les statistiques