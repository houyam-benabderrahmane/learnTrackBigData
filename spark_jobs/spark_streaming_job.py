"""
Spark Streaming Job pour LearnTrack
Q4: Détection temps réel des accès multi-régions
Q6: Calcul en temps réel des scores d'engagement
"""

from pyspark.sql import SparkSession
from pyspark.sql.functions import *
from pyspark.sql.types import *
from pyspark.sql.window import Window
from pymongo import MongoClient
import json

# Configuration
MONGO_URI = "mongodb://admin:admin123@mongodb:27017/learntrackHK"
KAFKA_BOOTSTRAP_SERVERS = "kafka:9093"
KAFKA_TOPIC = "student_activities"

def create_spark_session():
    """Créer une session Spark avec les dépendances MongoDB"""
    return SparkSession.builder \
        .appName("LearnTrack Streaming") \
        .config("spark.mongodb.input.uri", MONGO_URI) \
        .config("spark.mongodb.output.uri", MONGO_URI) \
        .config("spark.jars.packages", 
                "org.mongodb.spark:mongo-spark-connector_2.12:10.1.1,"
                "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.2") \
        .getOrCreate()

def detect_multi_region_access(df, time_window_minutes=30):
    """
    Q4: Détecter les accès depuis plusieurs régions dans une fenêtre temporelle
    """
    # Définir la fenêtre temporelle
    window_spec = Window.partitionBy("student_id").orderBy("timestamp")
    
    # Ajouter la région précédente et le timestamp précédent
    df_with_prev = df.withColumn("prev_region", lag("region").over(window_spec)) \
                     .withColumn("prev_timestamp", lag("timestamp").over(window_spec))
    
    # Calculer la différence de temps en minutes
    df_with_diff = df_with_prev.withColumn(
        "time_diff_minutes",
        (unix_timestamp("timestamp") - unix_timestamp("prev_timestamp")) / 60
    )
    
    # Filtrer les anomalies (régions différentes dans la fenêtre)
    anomalies = df_with_diff.filter(
        (col("region") != col("prev_region")) &
        (col("time_diff_minutes") <= time_window_minutes) &
        (col("prev_region").isNotNull())
    )
    
    return anomalies.select(
        "student_id",
        "region",
        "prev_region",
        "timestamp",
        "prev_timestamp",
        "time_diff_minutes",
        current_timestamp().alias("detected_at")
    )

def calculate_engagement_score(df):
    """
    Q6: Calculer le score d'engagement basé sur les activités récentes
    """
    # Agrégation par étudiant dans une fenêtre de 30 jours
    thirty_days_ago = current_date() - expr("INTERVAL 30 DAYS")
    
    recent_activities = df.filter(col("timestamp") >= thirty_days_ago)
    
    # Calculer les métriques par étudiant
    engagement_metrics = recent_activities.groupBy("student_id").agg(
        count("*").alias("activity_count"),
        countDistinct("activity_type").alias("unique_activity_types"),
        countDistinct(to_date("timestamp")).alias("active_days"),
        avg(when(col("activity_type") == "quiz_submit", col("score"))).alias("avg_quiz_score"),
        max("timestamp").alias("last_activity")
    )
    
    # Calcul du score (sur 100)
    scores = engagement_metrics.withColumn(
        "activity_score", least(lit(40), col("activity_count") / 100 * 40)
    ).withColumn(
        "diversity_score", col("unique_activity_types") / 5 * 30
    ).withColumn(
        "regularity_score", col("active_days") / 30 * 20
    ).withColumn(
        "quiz_score", coalesce(col("avg_quiz_score") / 100 * 10, lit(0))
    ).withColumn(
        "total_score",
        col("activity_score") + col("diversity_score") + 
        col("regularity_score") + col("quiz_score")
    ).withColumn(
        "updated_at", current_timestamp()
    )
    
    return scores.select(
        "student_id",
        round(col("total_score"), 2).alias("score"),
        "activity_count",
        "unique_activity_types",
        "active_days",
        "avg_quiz_score",
        "last_activity",
        "updated_at"
    )

def write_to_mongodb(df, collection):
    """Écrire le DataFrame dans MongoDB"""
    df.write \
        .format("mongodb") \
        .mode("append") \
        .option("database", "learntrackHK") \
        .option("collection", collection) \
        .save()

def process_batch(df, batch_id):
    """Traitement de chaque micro-batch"""
    print(f"\n{'='*60}")
    print(f"🔄 Processing Batch {batch_id}")
    print(f"{'='*60}")
    
    if df.isEmpty():
        print("⚠️  Batch vide, skip...")
        return
    
    # Q4: Détecter les anomalies multi-régions
    anomalies = detect_multi_region_access(df, time_window_minutes=30)
    
    if not anomalies.isEmpty():
        print(f"⚠️  {anomalies.count()} anomalie(s) détectée(s)")
        anomalies.show(5, truncate=False)
        
        # Écrire les alertes dans MongoDB
        write_to_mongodb(anomalies, "region_alerts")
    else:
        print("✅ Aucune anomalie détectée")
    
    # Q6: Calculer les scores d'engagement
    scores = calculate_engagement_score(df)
    
    if not scores.isEmpty():
        print(f"\n📊 {scores.count()} score(s) d'engagement calculé(s)")
        scores.orderBy(desc("score")).show(5, truncate=False)
        
        # Mettre à jour les scores dans MongoDB
        write_to_mongodb(scores, "engagement_scores")
    
    print(f"{'='*60}\n")

def streaming_from_kafka():
    """
    Mode streaming depuis Kafka
    """
    spark = create_spark_session()
    spark.sparkContext.setLogLevel("WARN")
    
    print("🚀 Démarrage du Spark Streaming (Source: Kafka)")
    print("📡 Écoute sur le topic:", KAFKA_TOPIC)
    
    # Lire depuis Kafka
    kafka_df = spark.readStream \
        .format("kafka") \
        .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP_SERVERS) \
        .option("subscribe", KAFKA_TOPIC) \
        .option("startingOffsets", "latest") \
        .load()
    
    # Schéma des données d'activité
    schema = StructType([
        StructField("student_id", IntegerType(), True),
        StructField("activity_type", StringType(), True),
        StructField("course_id", StringType(), True),
        StructField("timestamp", TimestampType(), True),
        StructField("region", StringType(), True),
        StructField("ip_address", StringType(), True),
        StructField("device", StringType(), True),
        StructField("score", IntegerType(), True)
    ])
    
    # Parser les données JSON
    activities_df = kafka_df.select(
        from_json(col("value").cast("string"), schema).alias("data")
    ).select("data.*")
    
    # Traitement par micro-batch
    query = activities_df.writeStream \
        .foreachBatch(process_batch) \
        .trigger(processingTime='30 seconds') \
        .start()
    
    query.awaitTermination()

def batch_from_mongodb():
    """
    Mode batch depuis MongoDB (pour test)
    """
    spark = create_spark_session()
    spark.sparkContext.setLogLevel("WARN")
    
    print("🚀 Démarrage du traitement Batch (Source: MongoDB)")
    
    # Lire les activités depuis MongoDB
    df = spark.read \
        .format("mongodb") \
        .option("database", "learntrackHK") \
        .option("collection", "activity_logs") \
        .load()
    
    # Q4: Détecter les anomalies
    print("\n" + "="*60)
    print("Q4: DÉTECTION MULTI-RÉGIONS")
    print("="*60)
    
    anomalies = detect_multi_region_access(df, time_window_minutes=30)
    
    if not anomalies.isEmpty():
        print(f"⚠️  {anomalies.count()} anomalie(s) détectée(s)")
        anomalies.show(10, truncate=False)
        write_to_mongodb(anomalies, "region_alerts")
    else:
        print("✅ Aucune anomalie détectée")
    
    # Q6: Calculer les scores
    print("\n" + "="*60)
    print("Q6: CALCUL DES SCORES D'ENGAGEMENT")
    print("="*60)
    
    scores = calculate_engagement_score(df)
    
    if not scores.isEmpty():
        print(f"📊 {scores.count()} score(s) calculé(s)")
        scores.orderBy(desc("score")).show(10, truncate=False)
        write_to_mongodb(scores, "engagement_scores")
    
    print("\n✅ Traitement terminé!")
    spark.stop()

if __name__ == "__main__":
    import sys
    
    mode = sys.argv[1] if len(sys.argv) > 1 else "batch"
    
    if mode == "streaming":
        streaming_from_kafka()
    else:
        batch_from_mongodb()