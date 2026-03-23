echo "Soumission du job : $1"
echo "Spark UI disponible sur : https://localhost:4040"
echo ""

docker exec -it spark-master /opt/spark/bin/spark-submit \ 
     --master