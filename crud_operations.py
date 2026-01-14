"""
CRUD Operations pour LearnTrack
Implémentation de toutes les requêtes (Q1-Q6)
"""

from pymongo import MongoClient
from datetime import datetime, timedelta



import os
from dotenv import load_dotenv
load_dotenv()
# MONGO_URI = "mongodb://admin:admin123@localhost:27017/"
# MONGO_URI = "mongodb://learntrack_user:learntrack_pass@localhost:27017/learntrackHK?authSource=learntrackHK"
MONGO_URI = os.getenv("MONGO_URI", "mongodb://localhost:27017")
DB_NAME = os.getenv("DB_NAME", "learntrackHK")

class LearnTrackCRUD:
    def __init__(self):
        self.client = MongoClient(MONGO_URI)
        self.db = self.client[DB_NAME]
        
    # ==================== Q1 : INSERT ACTIVITY LOGS ====================
    def insert_activity_logs(self, activities):
        """
        Q1: Insert activity logs of 10 students
        """
        print("\n" + "="*60)
        print("Q1 : INSERTION DES LOGS D'ACTIVITÉ")
        print("="*60)
        
        try:
            if isinstance(activities, list):
                result = self.db.activity_logs.insert_many(activities)
                print(f" {len(result.inserted_ids)} logs insérés avec succès")
                return result.inserted_ids
            else:
                result = self.db.activity_logs.insert_one(activities)
                print(f" 1 log inséré avec ID : {result.inserted_id}")
                return result.inserted_id
                
        except Exception as e:
            print(f" Erreur lors de l'insertion : {e}")
            return None
    
    # ==================== Q2 : RETRIEVE LAST 20 ACTIVITIES ====================
    def get_last_activities(self, student_id, limit=20):
        """
        Q2: Retrieve last 20 activities for a student
        Utilise l'index (student_id, timestamp) pour performance optimale
        """
        print("\n" + "="*60)
        print(f"Q2 : DERNIÈRES {limit} ACTIVITÉS - Student_{student_id}")
        print("="*60)
        
        try:
            # Query optimisée avec index
            activities = list(self.db.activity_logs.find(
                {"student_id": student_id}
            ).sort("timestamp", -1).limit(limit))
            
            print(f" {len(activities)} activités trouvées\n")
            
            # Affichage formaté
            for i, activity in enumerate(activities, 1):  # Afficher les 5 premières
                print(f"{i}. [{activity['timestamp'].strftime('%Y-%m-%d %H:%M:%S')}] "
                      f"{activity['activity_type']} - {activity['course_id']} "
                      f"(Région: {activity['region']})")
            
            # if len(activities) > 5:
            #     print(f"   ... et {len(activities) - 5} autres activités")
            
            return activities
            
        except Exception as e:
            print(f" Erreur : {e}")
            return []
    
    # ==================== Q3 : UPDATE STUDENT PROFILE ====================
    def update_student_profile(self, student_id, updates):
        """
        Q3: Update student profile (progress, contact info)
        """
        print("\n" + "="*60)
        print(f"Q3 : MISE À JOUR DU PROFIL - Student_{student_id}")
        print("="*60)
        
        try:
            # Ajouter le timestamp de mise à jour
            updates["updated_at"] = datetime.now()
            
            result = self.db.student_profiles.update_one(
                {"student_id": student_id},
                {"$set": updates}
            )
            
            if result.matched_count > 0:
                print(f" Profil mis à jour avec succès")
                print(f"   Champs modifiés : {', '.join(updates.keys())}")
                
                # Afficher le profil mis à jour
                updated_profile = self.db.student_profiles.find_one({"student_id": student_id})
                print(f"\n Profil actuel :")
                print(f"   Nom : {updated_profile.get('name')}")
                print(f"   Email : {updated_profile.get('email')}")
                print(f"   Téléphone : {updated_profile.get('phone')}")
                print(f"   Progression : {updated_profile.get('progress')}")
                
                return True
            else:
                print(f"  Aucun profil trouvé pour Student_{student_id}")
                return False
                
        except Exception as e:
            print(f" Erreur : {e}")
            return False
    
    # ==================== Q4 : DETECT MULTI-REGION ACCESS ====================
    def detect_region_anomalies(self, time_window_minutes=30):
        """
        Q4: Detect students accessing content from multiple regions 
        in short time windows (possible account sharing)
        """
        print("\n" + "="*60)
        print(f"Q4 : DÉTECTION ACCÈS MULTI-RÉGIONS (Fenêtre: {time_window_minutes} min)")
        print("="*60)


        try:
            # Pipeline d'agrégation MongoDB
            pipeline = [
                # Trier par étudiant et timestamp
                {"$sort": {"student_id": 1, "timestamp": -1}},
                
                # Grouper par étudiant avec les régions et timestamps
                {"$group": {
                    "_id": "$student_id",
                    "activities": {
                        "$push": {
                            "region": "$region",
                            "timestamp": "$timestamp",
                            "activity_type": "$activity_type",
                            "course_id": "$course_id"
                        }
                    }
                }}
            ]
            
            results = list(self.db.activity_logs.aggregate(pipeline))
            
            suspicious_students = []
            
            for student_data in results:
                student_id = student_data["_id"]
                activities = student_data["activities"]
                
                # Analyser les fenêtres temporelles
                for i in range(len(activities) - 1):
                    current = activities[i]
                    next_activity = activities[i + 1]
                    
                    time_diff = abs((current["timestamp"] - next_activity["timestamp"]).total_seconds() / 60)
                    
                    # Si régions différentes dans la fenêtre temporelle
                    if (current["region"] != next_activity["region"] and 
                        time_diff <= time_window_minutes):
                        
                        alert = {
                            "student_id": student_id,
                            "region1": current["region"],
                            "region2": next_activity["region"],
                            "time1": current["timestamp"],
                            "time2": next_activity["timestamp"],
                            "time_diff_minutes": round(time_diff, 2),
                            "detected_at": datetime.now()
                        }
                        
                        suspicious_students.append(alert)
                        
                        # Enregistrer l'alerte dans la base
                        self.db.region_alerts.insert_one(alert)
                        break  # Une alerte par étudiant suffit
            
            # Afficher les résultats
            if suspicious_students:
                print(f"  {len(suspicious_students)} étudiant(s) suspect(s) détecté(s) !\n")
                
                for alert in suspicious_students:
                    print(f" Student_{alert['student_id']} :")
                    print(f"   Région 1 : {alert['region1']} à {alert['time1'].strftime('%H:%M:%S')}")
                    print(f"   Région 2 : {alert['region2']} à {alert['time2'].strftime('%H:%M:%S')}")
                    print(f"   Différence : {alert['time_diff_minutes']} minutes")
                    print(f"    Partage de compte possible !\n")
            else:
                print(" Aucune activité suspecte détectée")
            
            return suspicious_students
            
        except Exception as e:
            print(f" Erreur : {e}")
            return []
    
    # ==================== Q5 : DAILY COURSE ENGAGEMENT REPORTS ====================
    def generate_daily_report(self, date=None):
        """
        Q5: Generate daily course engagement reports
        """
        if date is None:
            date = datetime.now().date()
        
        print("\n" + "="*60)
        print(f"Q5 : RAPPORT QUOTIDIEN D'ENGAGEMENT - {date}")
        print("="*60)
        
        try:
            # Définir la plage temporelle (jour complet)
            start_time = datetime.combine(date, datetime.min.time())
            end_time = datetime.combine(date, datetime.max.time())
            
            # Pipeline d'agrégation par cours
            pipeline = [
                # Filtrer par date
                {"$match": {
                    "timestamp": {"$gte": start_time, "$lte": end_time}
                }},
                
                # Grouper par cours
                {"$group": {
                    "_id": "$course_id",
                    "total_activities": {"$sum": 1},
                    "unique_students": {"$addToSet": "$student_id"},
                    "activity_types": {"$push": "$activity_type"},
                    "total_video_time": {
                        "$sum": {
                            "$cond": [
                                {"$eq": ["$activity_type", "video_watch"]},
                                "$duration_seconds",
                                0
                            ]
                        }
                    }
                }},
                
                # Calculer les métriques finales
                {"$project": {
                    "course_id": "$_id",
                    "total_activities": 1,
                    "unique_students_count": {"$size": "$unique_students"},
                    # "avg_activities_per_student": {
                    #     "$divide": ["$total_activities", {"$size": "$unique_students"}]
                    # },
                    "avg_activities_per_student": {
                        "$cond": [
                            { "$gt": [ { "$size": "$unique_students" }, 0 ] },
                            { "$divide": [ "$total_activities", { "$size": "$unique_students" } ] },
                            0
                        ]
                    },

                    
                    "total_video_hours": {
                        "$divide": ["$total_video_time", 3600]
                    },
                    "quiz_attempts": {
                        "$size": {
                            "$filter": {
                                "input": "$activity_types",
                                "as": "type",
                                "cond": {"$in": ["$$type", ["quiz_attempt", "quiz_submit"]]}
                            }
                        }
                    }
                }},
                
                # Trier par nombre d'activités
                {"$sort": {"total_activities": -1}}
            ]
            
            reports = list(self.db.activity_logs.aggregate(pipeline))
            
            if reports:
                print(f" {len(reports)} cours analysés\n")
                
                for i, report in enumerate(reports, 1):
                    print(f"{i}.  {report['_id']}")
                    print(f"   • Total activités : {report['total_activities']}")
                    print(f"   • Étudiants actifs : {report['unique_students_count']}")
                    print(f"   • Moy. activités/étudiant : {report['avg_activities_per_student']:.2f}")
                    print(f"   • Heures de vidéo : {report['total_video_hours']:.2f}h")
                    print(f"   • Tentatives quiz : {report['quiz_attempts']}\n")
                
                # Sauvegarder dans la collection daily_reports
                report_doc = {
                    "date": date.isoformat(),
                    "courses": reports,
                    "generated_at": datetime.now()
                }
                self.db.daily_reports.insert_one(report_doc)
                print(" Rapport sauvegardé dans daily_reports")
            else:
                print("  Aucune activité trouvée pour cette date")
            
            return reports
            
        except Exception as e:
            print(f" Erreur : {e}")
            return []
    
    # ==================== Q6 : MAINTAIN ENGAGEMENT SCORE ====================
    def calculate_engagement_score(self, student_id):
        """
        Q6: Maintain engagement score per student
        Score basé sur : nombre d'activités, types d'activités, régularité
        """
        print("\n" + "="*60)
        print(f"Q6 : CALCUL DU SCORE D'ENGAGEMENT - Student_{student_id}")
        print("="*60)
        
        try:
            # Récupérer les activités des 30 derniers jours
            thirty_days_ago = datetime.now() - timedelta(days=30)
            
            activities = list(self.db.activity_logs.find({
                "student_id": student_id,
                "timestamp": {"$gte": thirty_days_ago}
            }))
            
            if not activities:
                print("  Aucune activité récente trouvée")
                return 0
            
            # Calcul du score (sur 100)
            score_components = {
                "activity_count": 0,      # 40 points max
                "activity_diversity": 0,  # 30 points max
                "regularity": 0,          # 20 points max
                "quiz_performance": 0     # 10 points max
            }
            
            # 1. Score basé sur le nombre d'activités (40 points)
            activity_count = len(activities)
            score_components["activity_count"] = min(40, (activity_count / 100) * 40)
            
            # 2. Score de diversité des activités (30 points)
            unique_types = len(set(a["activity_type"] for a in activities))
            score_components["activity_diversity"] = (unique_types / len(set(["page_view", "video_watch", "quiz_attempt", "quiz_submit", "assignment_submit"]))) * 30
            
            # 3. Score de régularité (20 points) - nombre de jours actifs
            unique_days = len(set(a["timestamp"].date() for a in activities))
            score_components["regularity"] = (unique_days / 30) * 20
            
            # 4. Performance aux quiz (10 points)
            quiz_scores = [a.get("score", 0) for a in activities if a.get("activity_type") == "quiz_submit" and a.get("score")]
            if quiz_scores:
                avg_quiz_score = sum(quiz_scores) / len(quiz_scores)
                score_components["quiz_performance"] = (avg_quiz_score / 100) * 10
            
            # Score total
            total_score = sum(score_components.values())
            
            # Mettre à jour dans la base
            self.db.engagement_scores.update_one(
                {"student_id": student_id},
                {
                    "$set": {
                        "score": round(total_score, 2),
                        "score_breakdown": score_components,
                        "activities_count": activity_count,
                        "last_activity": max(a["timestamp"] for a in activities),
                        "updated_at": datetime.now()
                    }
                },
                upsert=True
            )
            
            # Afficher les résultats
            print(f" Score calculé : {total_score:.2f}/100\n")
            print(" Détails du score :")
            print(f"   • Nombre d'activités : {score_components['activity_count']:.2f}/40")
            print(f"   • Diversité : {score_components['activity_diversity']:.2f}/30")
            print(f"   • Régularité : {score_components['regularity']:.2f}/20")
            print(f"   • Performance quiz : {score_components['quiz_performance']:.2f}/10")
            print(f"\n   Total : {activity_count} activités sur {unique_days} jours")
            
            return total_score
            
        except Exception as e:
            print(f" Erreur : {e}")
            return 0
    
    def get_top_students_by_engagement(self, limit=10):
        """Obtenir le classement des étudiants par score d'engagement"""
        print("\n" + "="*60)
        print(f"🏆 TOP {limit} ÉTUDIANTS PAR SCORE D'ENGAGEMENT")
        print("="*60)
        
        try:
            top_students = list(self.db.engagement_scores.find()
                              .sort("score", -1)
                              .limit(limit))
            
            for i, student in enumerate(top_students, 1):
                print(f"{i}. Student_{student['student_id']} : {student['score']:.2f}/100 "
                      f"({student['activities_count']} activités)")
            
            return top_students
            
        except Exception as e:
            print(f" Erreur : {e}")
            return []

def main():
    print(" LearnTrack CRUD Operations Demo")
    print("="*60)
    
    crud = LearnTrackCRUD()
    
    # Test Q2 : Récupérer les dernières activités
    crud.get_last_activities(student_id=1, limit=20)
    
    # Test Q3 : Mettre à jour un profil
    crud.update_student_profile(
        student_id=1,
        updates={
            "phone": "+213 555 123 456",
            "progress.courses_completed": 2,
            "progress.total_study_hours": 150
        }
    )
    
    # Test Q4 : Détecter les anomalies multi-régions
    crud.detect_region_anomalies(time_window_minutes=30)
    
    # Test Q5 : Générer un rapport quotidien
    crud.generate_daily_report(date=datetime.now().date())
    
    # Test Q6 : Calculer les scores d'engagement
    for student_id in range(1, 6):
        crud.calculate_engagement_score(student_id)
    
    # Afficher le classement
    crud.get_top_students_by_engagement(limit=5)
    
    print("\n Démonstration terminée !")

if __name__ == "__main__":
    main()