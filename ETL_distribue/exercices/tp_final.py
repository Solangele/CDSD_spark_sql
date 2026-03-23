from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.window import Window
from pyspark.sql.types import *
import random
from datetime import datetime, timedelta
import re
from pyspark.sql.functions import regexp_extract, col, when, to_timestamp, hour, to_date



spark = SparkSession.builder \
    .appName("TP_LogAnalysis") \
    .master("local[*]") \
    .config("spark.sql.adaptive.enabled", "true") \
    .config("spark.hadoop.fs.file.impl", "org.apache.hadoop.fs.RawLocalFileSystem") \
    .config("spark.hadoop.mapreduce.fileoutputcommitter.algorithm.version", "2") \
    .config("spark.hadoop.mapreduce.fileoutputcommitter.marksuccessfuljobs", "false") \
    .getOrCreate()

spark.conf.set("spark.hadoop.fs.file.impl", "org.apache.hadoop.fs.RawLocalFileSystem")

print(f"Spark Version: {spark.version}")


def generate_logs(n_logs=10000):
    """Génère des logs Apache réalistes"""
    
    ips = [f"192.168.1.{i}" for i in range(1, 50)] + \
          [f"10.0.0.{i}" for i in range(1, 30)] + \
          ["203.0.113.42", "198.51.100.23"]  # IPs suspectes
    
    paths = [
        "/", "/index.html", "/about", "/contact",
        "/products", "/products/1", "/products/2", "/products/3",
        "/api/users", "/api/products", "/api/orders",
        "/login", "/logout", "/register",
        "/static/css/style.css", "/static/js/app.js",
        "/admin", "/admin/users",  # Tentatives admin
        "/.env", "/wp-admin", "/phpmyadmin",  # Tentatives malveillantes
    ]
    
    methods = ["GET"] * 80 + ["POST"] * 15 + ["PUT"] * 3 + ["DELETE"] * 2
    
    # Status codes avec poids réalistes
    statuses = [200] * 70 + [201] * 5 + [301] * 5 + [302] * 5 + \
               [400] * 3 + [401] * 3 + [403] * 2 + [404] * 5 + [500] * 2
    
    user_agents = [
        "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36",
        "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36",
        "Mozilla/5.0 (iPhone; CPU iPhone OS 14_0 like Mac OS X)",
        "Mozilla/5.0 (Linux; Android 10) AppleWebKit/537.36",
        "curl/7.68.0",
        "python-requests/2.25.1",
        "-",  # Bot sans user-agent
    ]
    
    logs = []
    base_time = datetime(2024, 1, 15, 0, 0, 0)
    
    for i in range(n_logs):
        # Progression temporelle avec variations
        time_offset = timedelta(seconds=random.randint(0, 86400 * 3))  # 3 jours
        log_time = base_time + time_offset
        
        ip = random.choice(ips)
        method = random.choice(methods)
        path = random.choice(paths)
        status = random.choice(statuses)
        size = random.randint(100, 50000) if status == 200 else random.randint(0, 500)
        user_agent = random.choice(user_agents)
        referer = random.choice(["-", "https://www.google.com", "https://example.com"])
        
        # Simuler des attaques de certaines IPs
        if ip in ["203.0.113.42", "198.51.100.23"]:
            path = random.choice(["/admin", "/.env", "/wp-admin", "/login"])
            status = random.choice([401, 403, 404])
        
        # Format Apache Combined Log
        timestamp = log_time.strftime("%d/%b/%Y:%H:%M:%S +0000")
        log_line = f'{ip} - - [{timestamp}] "{method} {path} HTTP/1.1" {status} {size} "{referer}" "{user_agent}"'
        logs.append(log_line)
    
    # Ajouter quelques lignes malformées (5%)
    n_bad = int(n_logs * 0.05)
    bad_logs = [
        "invalid log line",
        "192.168.1.1 - - malformed",
        "",
        "# comment line",
    ]
    for _ in range(n_bad):
        idx = random.randint(0, len(logs) - 1)
        logs.insert(idx, random.choice(bad_logs))
    
    return logs

# Générer les logs
log_lines = generate_logs(50000)
print(f"Logs générés: {len(log_lines)}")
print("\nExemples:")
for line in log_lines[:5]:
    print(line)


# Créer un RDD puis DataFrame des logs
logs_rdd = spark.sparkContext.parallelize(log_lines)
logs_raw = spark.createDataFrame(logs_rdd.map(lambda x: (x,)), ["value"])
print(f"Nombre de lignes: {logs_raw.count()}")

# invalid log line
# 10.0.0.2 - - [16/Jan/2024:07:40:35 +0000] "GET /static/css/style.css HTTP/1.1" 401 457 "-" "-"
# 192.168.1.17 - - [16/Jan/2024:14:42:14 +0000] "PUT /phpmyadmin HTTP/1.1" 200 25389 "https://www.google.com" "Mozilla/5.0 (iPhone; CPU iPhone OS 14_0 like Mac OS X)"
# 192.168.1.26 - - [17/Jan/2024:01:52:17 +0000] "POST /login HTTP/1.1" 302 122 "https://www.google.com" "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36"
# 192.168.1.3 - - [15/Jan/2024:05:18:13 +0000] "GET /.env HTTP/1.1" 302 410 "https://example.com" "Mozilla/5.0 (Linux; Android 10) AppleWebKit/537.36"


# Définir le pattern regex
# Format: IP - - [timestamp] "METHOD PATH HTTP/1.1" STATUS SIZE "REFERER" "USER-AGENT"
APACHE_PATTERN = r'^(\S+) - - \[(.*?)\] "(\S+)\s+(\S+)\s+.*?" (\d{3}) (\d+|-) "(.*?)" "(.*?)"'

# Parser les logs
logs_parsed = logs_raw.select(
    regexp_extract(col("value"), APACHE_PATTERN, 1).alias("ip"),
    regexp_extract(col("value"), APACHE_PATTERN, 2).alias("timestamp"),
    regexp_extract(col("value"), APACHE_PATTERN, 3).alias("method"),
    regexp_extract(col("value"), APACHE_PATTERN, 4).alias("path"),
    regexp_extract(col("value"), APACHE_PATTERN, 5).cast("int").alias("status"),
    regexp_extract(col("value"), APACHE_PATTERN, 6).cast("int").alias("size"),
    regexp_extract(col("value"), APACHE_PATTERN, 7).alias("referer"),
    regexp_extract(col("value"), APACHE_PATTERN, 8).alias("user_agent")
).filter(col("ip") != "") 


# Afficher le résultat
logs_parsed.show(5, truncate=False)


# Convertir les types
# - timestamp: to_timestamp avec format "dd/MM/yyyy:HH:mm:ss Z"
# - status: integer
# - size: long (gérer les "-")

logs_typed = logs_parsed.withColumn(
    "timestamp", 
    to_timestamp(col("timestamp"), "dd/MMM/yyyy:HH:mm:ss Z")
).withColumn(
    "status", 
    col("status").cast("int")
).withColumn(
    "size", 
    when(col("size") == "-", "0")
    .otherwise(col("size"))
    .cast("long")
)

logs_typed.printSchema()
# root
#  |-- ip: string (nullable = true)
#  |-- timestamp: timestamp (nullable = true)
#  |-- method: string (nullable = true)
#  |-- path: string (nullable = true)
#  |-- status: integer (nullable = true)
#  |-- size: long (nullable = true)
#  |-- referer: string (nullable = true)
#  |-- user_agent: string (nullable = true)

logs_typed.show(5)



# Calculer le taux de validité
total_lines = logs_raw.count()
valid_lines = logs_parsed.filter(col("ip") != "").count()
invalid_lines = total_lines - valid_lines

logs_parsed = logs_raw.withColumn(
    "is_valid", 
    F.regexp_extract(col("value"), APACHE_PATTERN, 1) != ""
)

valid_lines = logs_parsed.filter(col("is_valid") == True).count()
invalid_lines = total_lines - valid_lines

print(f"Total: {total_lines}")
print(f"Valides: {valid_lines} ({valid_lines/total_lines*100:.2f}%)")
print(f"Invalides: {invalid_lines} ({invalid_lines/total_lines*100:.2f}%)")



# Requêtes par heure
# Ajouter une colonne hour et grouper
hourly_traffic = logs_typed.withColumn(
    "hour", 
    hour(col("timestamp"))
    ).groupBy("hour") \
     .count() \
     .orderBy("hour")

print("Répartition des requêtes par heure :")
hourly_traffic.show(24)


# Distribution des codes HTTP
# Grouper par status, compter, calculer le pourcentage
total_count = logs_typed.count()

status_distribution = logs_typed.groupBy("status") \
    .count() \
    .withColumn(
        "pourcentage", 
        F.round((F.col("count") / total_count) * 100, 2)
    ) \
    .orderBy(F.desc("count"))

print("Distribution des codes de statut HTTP :")
status_distribution.show()


# Top 10 des pages les plus visitées
top10Logs = logs_typed.groupBy("path") \
    .agg(F.count("*").alias("nbPath")) \
    .orderBy(F.col("nbPath").desc()) \
    .limit(10)
print("Top 10 des pages les plus visitées :")
top10Logs.show(truncate=False)


# Top 10 des IPs les plus actives
top10IPs = logs_typed.groupBy("ip") \
    .agg(F.count("*").alias("nbIp")) \
    .orderBy(F.col("nbIp").desc()) \
    .limit(10)
print("Top 10 des IP les plus utilisés :")
top10IPs.show(truncate=False)


# Répartition par méthode HTTP
methodeHttp = logs_typed.groupBy("method") \
    .agg(F.count("*").alias("nbMethod")) \
    .orderBy(F.col("nbMethod").desc()) 
print("Nombre d'utilisation par méthode :")
methodeHttp.show(truncate=False)


# Identifier les IPs suspectes
# Critères:
# - Plus de 500 requêtes
# - Ou plus de 50% d'erreurs (4xx/5xx)
ip_stats = logs_typed.groupBy("ip") \
    .agg(
    F.count("*").alias("total_requetes"),
    F.sum(F.when(F.col("status") >= 400, 1).otherwise(0)).alias("nb_erreurs")
)
 
suspect_ips = ip_stats.withColumn(
    "taux_erreur", 
    F.round((F.col("nb_erreurs") / F.col("total_requetes")) * 100, 2)
).filter(
    (F.col("total_requetes") > 500) | (F.col("taux_erreur") > 50)
)

print("IPs suspectes (Volume > 500 ou > 50% d'erreurs) :")
suspect_ips.orderBy(F.desc("total_requetes")).show()


# Tentatives d'accès malveillantes
# Paths suspects: /admin, /.env, /wp-admin, /phpmyadmin
paths_sensibles = ["/admin", "/.env", "/wp-admin", "/phpmyadmin"]

tentatives_malveillantes = logs_typed.filter(
    F.col("path").rlike("|".join(paths_sensibles))
)

security_report = tentatives_malveillantes.groupBy("ip").agg(
    F.count("*").alias("nb_tentatives"),
    F.collect_set("path").alias("chemins_vises"), # Liste les chemins uniques tentés
    F.countDistinct("path").alias("diversite_attaque")
).orderBy(F.desc("nb_tentatives"))

print("Rapport de sécurité : Tentatives sur chemins sensibles")
security_report.show(truncate=False)


# Détecter les pics de trafic
# Utiliser une window function pour calculer la moyenne mobile
# Identifier les heures avec trafic > 2 écarts-types de la moyenne
traffic_by_hour = logs_typed.withColumn("hour", F.hour("timestamp")) \
    .groupBy("hour") \
    .count()

window_globale = Window.partitionBy()

stats_df = traffic_by_hour.withColumn(
    "moyenne_globale", F.avg("count").over(window_globale)
).withColumn(
    "ecart_type", F.stddev("count").over(window_globale)
)

pics_trafic = stats_df.withColumn(
    "seuil_alerte", F.col("moyenne_globale") + (F.col("ecart_type") * 2)
).withColumn(
    "est_un_pic", F.col("count") > F.col("seuil_alerte")
)

print("Détection des pics de trafic (Anomalies statistiques) :")
pics_trafic.orderBy("hour").show()


print("ALERTES : Heures avec un trafic anormalement élevé :")
pics_trafic.filter(F.col("est_un_pic") == True).show()


# Analyser les erreurs 5xx
# Grouper par path et compter les erreurs 5xx
# Identifier les endpoints problématiques
logs_5xx = logs_typed.filter((F.col("status") >= 500) & (F.col("status") < 600))

endpoints_problematiques = logs_5xx.groupBy("path").agg(
    F.count("*").alias("nb_erreurs_5xx"),
    F.countDistinct("ip").alias("utilisateurs_impactes"),
    F.collect_set("status").alias("codes_observes")
).orderBy(F.desc("nb_erreurs_5xx"))

print("Rapport de stabilité : Endpoints générant le plus d'erreurs 5xx")
endpoints_problematiques.show(truncate=False)


# Ajouter une colonne date pour le partitionnement
# Sauvegarder en Parquet partitionné
output_path = "C:/temp/resultats_tp_logs"

print("Tentative de sauvegarde via Pandas (Contournement de l'erreur Windows)...")

try:
    logs_final = logs_typed.withColumn("date_partition", to_date(col("timestamp")))


    df_pandas = logs_final.toPandas()

    import os
    output_dir = "C:/temp/logs_tp_final"
    if not os.path.exists(output_dir):
        os.makedirs(output_dir)
        
    output_file = os.path.join(output_dir, "resultats_logs.csv")
    df_pandas.to_csv(output_file, index=False, sep=";")

    print("-" * 40)
    print(f"SUCCÈS TOTAL ! Fichier créé ici : {output_file}")
    print("Ton TP est maintenant terminé et les données sont sauvegardées.")
    print("-" * 40)

except Exception as e:
    print(f"Même Pandas a échoué : {e}")
    print("Affichage des 20 premières lignes pour ton rapport :")
    logs_final.show(20)



# Créer un rapport de synthèse
# Combiner toutes les métriques dans un DataFrame de rapport
print("\n" + "="*50)
print("GÉNÉRATION DU RAPPORT DE SYNTHÈSE")
print("="*50)

total_logs = logs_typed.count()
error_rate = (logs_typed.filter(col("status") >= 400).count() / total_logs) * 100
unique_ips = logs_typed.select("ip").distinct().count()
volume_bytes = logs_typed.agg(F.sum("size")).collect()[0][0]


rapport_data = [
    ("Total des requêtes", str(total_logs)),
    ("Nombre d'IP uniques", str(unique_ips)),
    ("Taux d'erreur global (%)", f"{error_rate:.2f}%"),
    ("Volume total transféré (Go)", f"{volume_bytes / (1024**3):.4f}"),
    ("IP la plus active", top10IPs.first()["ip"] if top10IPs.count() > 0 else "N/A"),
    ("Page la plus visitée", top10Logs.first()["path"] if top10Logs.count() > 0 else "N/A")
]

summary_df = spark.createDataFrame(rapport_data, ["Indicateur", "Valeur"])

summary_df.show(truncate=False)

try:
    import os
    final_output_dir = "C:/temp/rapport_final_tp"
    if not os.path.exists(final_output_dir):
        os.makedirs(final_output_dir)
    
    with open(f"{final_output_dir}/synthese.txt", "w", encoding="utf-8") as f:
        f.write("RAPPORT DE SYNTHESE LOG ANALYSIS\n")
        f.write("="*35 + "\n")
        for row in rapport_data:
            f.write(f"{row[0]} : {row[1]}\n")
            
    print(f"\n✅ RÉUSSITE : Le rapport texte est créé ici : {final_output_dir}/synthese.txt")
except Exception as e:
    print(f"\n❌ Erreur finale : {e}")

print("="*50)

spark.stop()
print("TP terminé!")