# Source Code — Tugas Minggu 11 (Kelompok Smile)

- `ELT_Pipeline.ipynb`: notebook ELT (Bagian A batch, Bagian B streaming) beserta hasil eksekusinya di klaster laboratorium.
- `streaming/producer.py`: Extract jalur streaming (8 feed GTFS-Realtime → Kafka).
- `streaming/spark_elt.py`: Load dan Transform jalur streaming dalam satu aplikasi Spark Structured Streaming:
  query `gtfs-raw-load` menyalin pesan Kafka apa adanya ke MinIO (bronze), query `gtfs-transform` membaca bronze lalu
  menulis silver ke MinIO dan gold ke PostgreSQL.
- `streaming/gtfs_transform.py`: aturan transformasi GTFS-Realtime yang dipakai Spark dan notebook.
- `k8s/kafka-producer.yaml`: Kafka (satu broker KRaft) dan producer, sama dengan yang dipakai sejak Minggu 10.
- `k8s/streaming-elt.yaml`: Deployment Spark ELT dan volume checkpoint-nya.
- `k8s/elt-notebook-job.yaml`: Job yang mengeksekusi notebook dengan `jupyter nbconvert --execute`.

Kredensial dibaca dari Secret Kubernetes
(`mta-minio`, `mta-postgres`) melalui variabel lingkungan.
