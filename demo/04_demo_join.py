from pyspark.sql import SparkSession, Row
from pyspark.sql.types import StructField, StructType, StringType

spark = SparkSession.builder.master("local").appName("demo-join").getOrCreate()

# schéma de type
livresSchema = StructType([
    StructField("livre_id", StringType(), nullable = False),
    StructField("titre", StringType(), nullable = False),
    StructField("auteur_id", StringType(), nullable = True)
])


livresData = [
    Row("L1", "Livre 1", "A1"),
    Row("L2", "Livre 2", "A2"),
    Row("L3", "Livre 3", "A3"),
    Row("L4", "Livre 4", "A4"),
    Row("L5", "Livre 5", None)
]

livresRDD = spark.sparkContext.parallelize(livresData)
dfLivres = spark.createDataFrame(livresRDD,livresSchema)

auteurSchema = StructType([
    StructField("auteur_id", StringType(), nullable=False),
    StructField("nom", StringType(), nullable=False)
])

auteurData = [
    Row("A1", "Toto"),
    Row("A2", "Tata"),
    Row("A3", "Titi"),
    Row("A4", "Tutu")
]

auteursRDD = spark.sparkContext.parallelize(auteurData)
dfAuteurs = spark.createDataFrame(auteursRDD,auteurSchema)

dfLivres.show()
dfAuteurs.show()


# inner join -> seulement les livres avec un auteur
innerDF = dfLivres.join(dfAuteurs, ["auteur_id"], "inner")
innerDF.show()

# left join -> tous les livres et seulement les auteurs avec un livre
leftJoin = dfLivres.join(dfAuteurs, dfLivres["auteur_id"] == dfAuteurs["auteur_id"], "left")
leftJoin.show()

# Anti join -> tous les livres sans auteur
antiDf = dfLivres.join(dfAuteurs,["auteur_id"], "anti")
antiDf.show()
