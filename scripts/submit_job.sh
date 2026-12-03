
#!/bin/bash

if [ -z "$1" ]; then
    echo "Usage: ./scripts/submit_job.sh <chemin_script_dans_src>"
    echo "Exemple: ./scripts/submit_job.sh src/part1_cluster.py"
    exit 1
fi

docker exec -it sahlpay-spark-master /opt/spark/bin/spark-submit \
  --master spark://spark-master:7077 \
  /opt/spark/work-dir/$1
