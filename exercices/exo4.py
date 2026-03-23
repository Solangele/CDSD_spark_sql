from pyspark.sql import SparkSession
from pyspark.sql.types import StringType, DoubleType, IntegerType
from pyspark.sql.functions import udf, col

# session spark
spark = SparkSession.builder.master("local").appName("exo4_udf").getOrCreate()


ventesData = [
  ("CMD001", "Alice Martin", "2024-03-15", "Électronique", 1299.99, 1, "Premium", "alice.martin@email.com"),
  ("CMD002", "Bob Durand", "2024-03-16", "Vêtements", 89.50, 3, "Standard", "bob.durand@email.com"),
  ("CMD003", "Claire Dubois", "2024-03-17", "Maison", 45.00, 2, "Premium", "claire.dubois@email.com"),
  ("CMD004", "David Moreau", "2024-03-18", "Sport", 199.99, 1, "Standard", "david.moreau@email.com"),
  ("CMD005", "Emma Petit", "2024-03-19", "Électronique", 799.00, 2, "VIP", "emma.petit@email.com"),
  ("CMD006", "Frank Lambert", "2024-03-20", "Livres", 29.99, 5, "Standard", "frank.lambert@email.com"),
  ("CMD007", "Grace Bernard", "2024-03-21", "Beauté", 156.75, 1, "Premium", "grace.bernard@email.com"),
  ("CMD008", "Henri Rousseau", "2024-03-22", "Électronique", 2199.00, 1, "VIP", "henri.rousseau@email.com")
]

df = spark.createDataFrame(ventesData, ["id_commande", "nom_client", "date_commande", "categorie", "prix_unitaire", "quantite", "statut_client", "email"])


def classifierVente(prix_unitaire):
    if prix_unitaire < 50 :
        return "Vente faible"
    elif 50 <= prix_unitaire < 200 :
        return "Vente moyenne"
    elif 200 <= prix_unitaire < 1000 :
        return "Vente élevée"
    else :
        return "Vente premium"

classifierUdf = udf(classifierVente, StringType())


def calculerMontantTotal(prix_unitaire, quantite, statut_client) :
    total_brut = prix_unitaire * quantite
    if statut_client == "Premium" : 
        return total_brut * 0.95
    elif statut_client == "VIP" :
        return total_brut * 0.90
    else : 
        return total_brut

totalUdf = udf(calculerMontantTotal, DoubleType())

def calculerScoreFidelite(statut_client , montant_total , categorie) :
    bonus = 0
    if statut_client == "Standard" :
        bonus = 1
    elif statut_client == "Premium" :
        bonus = 2
    elif statut_client == "VIP" :
        bonus = 3
    else : 
        bonus = 0

    if categorie == "Électronique"  :
        bonus += 2
    elif categorie == "Sport" :
        bonus += 1
    else : 
        bonus
    
    if montant_total:
        bonus += int(montant_total // 100)

    return int(bonus)

fideliteUdf = udf(calculerScoreFidelite, IntegerType())
    
dfWithUdf = df.withColumn("classifierVente", classifierUdf(col("prix_unitaire")))\
              .withColumn("calculerMontantTotal", totalUdf(
                  col("prix_unitaire"), 
                  col("quantite"), 
                  col("statut_client")))\
              .withColumn("calculerScoreFidelite", fideliteUdf(
                  col("statut_client"),
                  col("calculerMontantTotal"),
                  col("categorie")
))

dfWithUdf.show()