"""
Spark Batch Job pour LearnTrack
Q5: Génération de rapports quotidiens d'engagement par cours
"""

from pyspark.sql import SparkSession
from pyspark.sql.functions import *
from pyspark.sql.types import *
from datetime import datetime, timedelta

MONGO_URI = "mongodb://admin:admin123@mongodb:27017/learntrackHK"

def create_spark_session():
    """Créer une session Spark"""
    return SparkSession.builder \
        .appName("LearnTrack Daily Reports") \
        .config("spark.mongodb.input.uri", MONGO_URI) \
        .config("spark.mongodb.output.uri", MONGO_URI) \
        .config("spark.jars.packages", 
                "org.mongodb.spark:mongo-spark-connector_2.12:10.1.1") \
        .getOrCreate()

def generate_daily_course_report(spark, target_date=None):
    """
    Q5: Générer un rapport quotidien d'engagement par cours
    """
    if target_date is None:
        target_date = datetime.now().date()
    
    print("\n" + "="*60)
    print(f"Q5: RAPPORT QUOTIDIEN - {target_date}")
    print("="*60)
    
    # Lire les activités depuis MongoDB
    df = spark.read \
        .format("mongodb") \
        .option("database", "learntrackHK") \
        .option("collection", "activity_logs") \
        .load()
    
    # Filtrer par date
    df_filtered = df.filter(
        to_date(col("timestamp")) == lit(target_date)
    )
    
    activities_count = df_filtered.count()
    print(f"📊 Activités du jour : {activities_count}")
    
    if activities_count == 0:
        print("⚠️  Aucune activité trouvée pour cette date")
        return None
    
    # ===== RAPPORT PAR COURS =====
    course_report = df_filtered.groupBy("course_id").agg(
        # Métriques générales
        count("*").alias("total_activities"),
        countDistinct("student_id").alias("unique_students"),
        
        # Activités par type
        sum(when(col("activity_type") == "video_watch", 1).otherwise(0)).alias("video_watches"),
        sum(when(col("activity_type") == "quiz_attempt", 1).otherwise(0)).alias("quiz_attempts"),
        sum(when(col("activity_type") == "quiz_submit", 1).otherwise(0)).alias("quiz_submits"),
        sum(when(col("activity_type") == "assignment_submit", 1).otherwise(0)).alias("assignments"),
        sum(when(col("activity_type") == "page_view", 1).otherwise(0)).alias("page_views"),
        
        # Temps de vidéo (en heures)
        round(sum(coalesce(col("duration_seconds"), lit(0))) / 3600, 2).alias("total_video_hours"),
        
        # Performance aux quiz
        round(avg(when(col("activity_type") == "quiz_submit", col("score"))), 2).alias("avg_quiz_score"),
        
        # Taux de complétion des quiz
        round(
            sum(when(col("activity_type") == "quiz_submit", 1).otherwise(0)) / 
            sum(when(col("activity_type") == "quiz_attempt", 1).otherwise(0)) * 100,
            2
        ).alias("quiz_completion_rate")
    )
    
    # Calculer le taux d'engagement
    course_report = course_report.withColumn(
        "avg_activities_per_student",
        round(col("total_activities") / col("unique_students"), 2)
    )
    
    # Ajouter la date et le timestamp
    course_report = course_report.withColumn("report_date", lit(target_date)) \
                                 .withColumn("generated_at", current_timestamp())
    
    # Trier par nombre total d'activités
    course_report = course_report.orderBy(desc("total_activities"))
    
    # Afficher le rapport
    print("\n📚 RAPPORT PAR COURS :")
    print("="*60)
    course_report.show(20, truncate=False)
    
    # ===== STATISTIQUES GLOBALES =====
    global_stats = df_filtered.agg(
        count("*").alias("total_activities"),
        countDistinct("student_id").alias("total_students"),
        countDistinct("course_id").alias("total_courses"),
        countDistinct("activity_type").alias("activity_types"),
        round(sum(coalesce(col("duration_seconds"), lit(0))) / 3600, 2).alias("total_video_hours")
    ).collect()[0]
    
    print("\n📈 STATISTIQUES GLOBALES :")
    print("="*60)
    print(f"Total activités : {global_stats['total_activities']}")
    print(f"Étudiants actifs : {global_stats['total_students']}")
    print(f"Cours actifs : {global_stats['total_courses']}")
    print(f"Types d'activités : {global_stats['activity_types']}")
    print(f"Heures de vidéo : {global_stats['total_video_hours']}h")
    print(f"Moyenne activités/étudiant : {global_stats['total_activities'] / global_stats['total_students']:.2f}")
    
    # ===== TOP ÉTUDIANTS DU JOUR =====
    top_students = df_filtered.groupBy("student_id").agg(
        count("*").alias("activities"),
        countDistinct("course_id").alias("courses_accessed")
    ).orderBy(desc("activities")).limit(10)
    
    print("\n🏆 TOP 10 ÉTUDIANTS DU JOUR :")
    print("="*60)
    top_students.show(10, truncate=False)
    
    # ===== ANALYSE TEMPORELLE (activités par heure) =====
    hourly_activity = df_filtered.withColumn("hour", hour(col("timestamp"))) \
        .groupBy("hour") \
        .agg(count("*").alias("activities")) \
        .orderBy("hour")
    
    print("\n⏰ DISTRIBUTION HORAIRE :")
    print("="*60)
    hourly_activity.show(24, truncate=False)
    
    # ===== SAUVEGARDER LE RAPPORT =====
    report_document = {
        "report_date": target_date.isoformat(),
        "generated_at": datetime.now(),
        "global_statistics": {
            "total_activities": int(global_stats['total_activities']),
            "total_students": int(global_stats['total_students']),
            "total_courses": int(global_stats['total_courses']),
            "total_video_hours": float(global_stats['total_video_hours'])
        }
    }
    
    # Convertir le rapport des cours en liste de dictionnaires
    courses_data = []
    for row in course_report.collect():
        courses_data.append({
            "course_id": row["course_id"],
            "total_activities": int(row["total_activities"]),
            "unique_students": int(row["unique_students"]),
            "video_watches": int(row["video_watches"]),
            "quiz_attempts": int(row["quiz_attempts"]),
            "quiz_submits": int(row["quiz_submits"]),
            "assignments": int(row["assignments"]),
            "page_views": int(row["page_views"]),
            "total_video_hours": float(row["total_video_hours"]),
            "avg_quiz_score": float(row["avg_quiz_score"]) if row["avg_quiz_score"] else None,
            "quiz_completion_rate": float(row["quiz_completion_rate"]) if row["quiz_completion_rate"] else None,
            "avg_activities_per_student": float(row["avg_activities_per_student"])
        })
    
    report_document["courses"] = courses_data
    
    # Écrire dans MongoDB
    spark_df = spark.createDataFrame([report_document])
    spark_df.write \
        .format("mongodb") \
        .mode("append") \
        .option("database", "learntrackHK") \
        .option("collection", "daily_reports") \
        .save()
    
    print("\n Rapport sauvegardé dans MongoDB (collection: daily_reports)")
    print("="*60 + "\n")
    
    return course_report

def generate_weekly_summary(spark):
    """
    Bonus: Générer un résumé hebdomadaire
    """
    print("\n" + "="*60)
    print(" RÉSUMÉ HEBDOMADAIRE (7 derniers jours)")
    print("="*60)
    
    # Lire les activités
    df = spark.read \
        .format("mongodb") \
        .option("database", "learntrackHK") \
        .option("collection", "activity_logs") \
        .load()
    
    # Filtrer les 7 derniers jours
    seven_days_ago = datetime.now() - timedelta(days=7)
    df_week = df.filter(col("timestamp") >= lit(seven_days_ago))
    
    # Agrégation hebdomadaire par cours
    weekly_summary = df_week.groupBy("course_id").agg(
        count("*").alias("total_activities"),
        countDistinct("student_id").alias("unique_students"),
        countDistinct(to_date("timestamp")).alias("active_days"),
        round(sum(coalesce(col("duration_seconds"), lit(0))) / 3600, 2).alias("total_video_hours")
    ).orderBy(desc("total_activities"))
    
    print("\n Activités par cours (7 derniers jours) :")
    weekly_summary.show(10, truncate=False)
    
    # Tendance quotidienne
    daily_trend = df_week.groupBy(to_date("timestamp").alias("date")).agg(
        count("*").alias("activities"),
        countDistinct("student_id").alias("students")
    ).orderBy("date")
    
    print("\n Tendance quotidienne :")
    daily_trend.show(7, truncate=False)

def compare_courses(spark):
    """
    Bonus: Comparaison de performance entre cours
    """
    print("\n" + "="*60)
    print(" COMPARAISON DE PERFORMANCE DES COURS")
    print("="*60)
    
    df = spark.read \
        .format("mongodb") \
        .option("database", "learntrackHK") \
        .option("collection", "activity_logs") \
        .load()
    
    # Métriques de performance
    performance = df.groupBy("course_id").agg(
        countDistinct("student_id").alias("enrollment"),
        round(avg(when(col("activity_type") == "quiz_submit", col("score"))), 2).alias("avg_score"),
        round(
            sum(when(col("activity_type") == "lecture_complete", 1).otherwise(0)) /
            countDistinct("student_id"),
            2
        ).alias("avg_lectures_per_student"),
        round(
            sum(when(col("activity_type") == "assignment_submit", 1).otherwise(0)) /
            countDistinct("student_id") * 100,
            2
        ).alias("assignment_completion_rate")
    ).orderBy(desc("enrollment"))
    
    print("\n Performance par cours :")
    performance.show(10, truncate=False)

if __name__ == "__main__":
    import sys
    
    spark = create_spark_session()
    spark.sparkContext.setLogLevel("WARN")
    
    print(" LearnTrack - Spark Batch Analytics")
    
    # Rapport quotidien (Q5)
    target_date = datetime.now().date() if len(sys.argv) < 2 else datetime.strptime(sys.argv[1], "%Y-%m-%d").date()
    generate_daily_course_report(spark, target_date)
    
    # Rapports bonus
    generate_weekly_summary(spark)
    compare_courses(spark)
    
    print("\n Tous les rapports générés avec succès !")
    spark.stop()
