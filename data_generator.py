"""
Générateur de données pour LearnTrack
Génère des logs d'activité étudiants réalistes
"""

import random
from datetime import datetime, timedelta
from pymongo import MongoClient
from faker import Faker
import json

fake = Faker()

# Configuration MongoDB
# MONGO_URI = "mongodb://admin:admin123@localhost:27017/?authSource=admin"
# DB_NAME = "learntrackHK"
import os
from dotenv import load_dotenv

load_dotenv()

MONGO_URI = os.getenv("MONGO_URI", "mongodb://localhost:27017")
DB_NAME = os.getenv("DB_NAME", "learntrackHK")


COURSES = [
    "CS101_Python", "CS102_DataStructures", "CS201_Algorithms",
    "DB101_SQL", "DB201_NoSQL", "ML101_Introduction",
    "WEB101_HTML_CSS", "WEB201_JavaScript", "AI101_Basics"
]

ACTIVITY_TYPES = [
    "page_view", "video_watch", "quiz_attempt", "quiz_submit",
    "assignment_submit", "forum_post", "resource_download",
    "lecture_complete", "login", "logout"
]

REGIONS = [
    "Africa_Algiers", "Europe_Paris", "Asia_Tokyo", 
    "America_New_York", "Europe_London", "Asia_Dubai",
    "America_Los_Angeles", "Australia_Sydney"
]

COUNTRIES = ["Algeria", "France", "USA", "UK", "Japan", "UAE", "Canada", "Australia"]

class DataGenerator:
    def __init__(self):
        self.client = MongoClient(MONGO_URI)
        self.db = self.client[DB_NAME]
        
    def generate_student_profile(self, student_id):
        """Génère un profil étudiant"""
        return {
            "student_id": student_id,
            "name": fake.name(),
            "email": f"student{student_id}@university.edu",
            "phone": fake.phone_number(),
            "enrollment_date": datetime.now() - timedelta(days=random.randint(0, 730)),
            "country": random.choice(COUNTRIES),
            "progress": {
                "courses_enrolled": random.sample(COURSES, k=random.randint(2, 5)),
                "courses_completed": random.randint(0, 3),
                "total_activities": 0,
                "total_study_hours": 0
            },
            "created_at": datetime.now(),
            "updated_at": datetime.now()
        }
    
    def generate_activity_log(self, student_id, timestamp=None):
        """Génère un log d'activité"""
        if timestamp is None:
            timestamp = datetime.now()
        
        activity_type = random.choice(ACTIVITY_TYPES)
        course_id = random.choice(COURSES)
        
        # Base du log
        log = {
            "student_id": student_id,
            "activity_type": activity_type,
            "course_id": course_id,
            "timestamp": timestamp,
            "region": random.choice(REGIONS),
            "ip_address": fake.ipv4(),
            "device": random.choice(["desktop", "mobile", "tablet"]),
            "browser": random.choice(["Chrome", "Firefox", "Safari", "Edge"])
        }
        
        # Ajouter des champs spécifiques selon le type d'activité
        if activity_type == "video_watch":
            log["duration_seconds"] = random.randint(60, 3600)
            log["completion_percentage"] = random.randint(0, 100)
            log["video_id"] = f"video_{random.randint(1, 100)}"
            
        elif activity_type in ["quiz_attempt", "quiz_submit"]:
            log["quiz_id"] = f"quiz_{random.randint(1, 50)}"
            log["score"] = random.randint(0, 100) if activity_type == "quiz_submit" else None
            log["num_questions"] = random.randint(5, 20)
            
        elif activity_type == "assignment_submit":
            log["assignment_id"] = f"assignment_{random.randint(1, 30)}"
            log["file_size_mb"] = round(random.uniform(0.1, 10.0), 2)
            
        elif activity_type == "page_view":
            log["page_url"] = f"/course/{course_id}/lesson/{random.randint(1, 20)}"
            log["time_spent_seconds"] = random.randint(10, 600)
            
        elif activity_type == "resource_download":
            log["resource_type"] = random.choice(["pdf", "slides", "code", "dataset"])
            log["resource_name"] = fake.file_name()
        
        return log
    
    def generate_batch_activities(self, num_students=10, activities_per_student=50):
        """Génère des activités pour plusieurs étudiants (Q1)"""
        print(f"\n Génération de {activities_per_student} activités pour {num_students} étudiants...")
        
        activity_logs = []
        
        for student_id in range(1, num_students + 1):
            # Créer le profil si n'existe pas
            if not self.db.student_profiles.find_one({"student_id": student_id}):
                profile = self.generate_student_profile(student_id)
                self.db.student_profiles.insert_one(profile)
                print(f" Profil créé pour Student_{student_id}")
            
            # Générer les activités sur les 30 derniers jours
            for i in range(activities_per_student):
                days_ago = random.randint(0, 30)
                hours_ago = random.randint(0, 23)
                minutes_ago = random.randint(0, 59)
                
                timestamp = datetime.now() - timedelta(
                    days=days_ago, 
                    hours=hours_ago, 
                    minutes=minutes_ago
                )
                
                activity = self.generate_activity_log(student_id, timestamp)
                activity_logs.append(activity)
        
        # Insertion en batch dans MongoDB
        if activity_logs:
            result = self.db.activity_logs.insert_many(activity_logs)
            print(f" {len(result.inserted_ids)} activités insérées dans MongoDB")
        
        return activity_logs
    
    def generate_suspicious_activities(self, student_id):
        """Génère des activités suspectes (multi-régions) pour tester Q4"""
        print(f"\n Génération d'activités suspectes pour Student_{student_id}...")
        
        activities = []
        base_time = datetime.now()
        
        # Activités depuis différentes régions en 10 minutes
        regions = ["Africa_Algiers", "America_New_York", "Asia_Tokyo"]
        
        for i, region in enumerate(regions):
            timestamp = base_time + timedelta(minutes=i*3)
            activity = self.generate_activity_log(student_id, timestamp)
            activity["region"] = region
            activities.append(activity)
        
        if activities:
            self.db.activity_logs.insert_many(activities)
            print(f" {len(activities)} activités suspectes générées")
        
        return activities
    
    def initialize_engagement_scores(self):
        """Initialise les scores d'engagement pour Q6"""
        print("\n Initialisation des scores d'engagement...")
        
        students = self.db.student_profiles.find()
        
        for student in students:
            score_doc = {
                "student_id": student["student_id"],
                "score": random.randint(0, 100),
                "activities_count": 0,
                "last_activity": datetime.now(),
                "updated_at": datetime.now()
            }
            
            self.db.engagement_scores.update_one(
                {"student_id": student["student_id"]},
                {"$set": score_doc},
                upsert=True
            )
        
        print(" Scores d'engagement initialisés")
    
    def show_statistics(self):
        """Affiche les statistiques de la base de données"""
        print("\n" + "="*60)
        print(" STATISTIQUES DE LA BASE DE DONNÉES")
        print("="*60)
        
        print(f" Profils étudiants : {self.db.student_profiles.count_documents({})}")
        print(f" Logs d'activité : {self.db.activity_logs.count_documents({})}")
        print(f" Scores d'engagement : {self.db.engagement_scores.count_documents({})}")
        
        print("\n Top 3 étudiants par nombre d'activités :")
        pipeline = [
            {"$group": {"_id": "$student_id", "count": {"$sum": 1}}},
            {"$sort": {"count": -1}},
            {"$limit": 3}
        ]
        
        for doc in self.db.activity_logs.aggregate(pipeline):
            print(f"   Student_{doc['_id']} : {doc['count']} activités")
        
        print("\n Distribution des activités par cours :")
        pipeline = [
            {"$group": {"_id": "$course_id", "count": {"$sum": 1}}},
            {"$sort": {"count": -1}},
            {"$limit": 5}
        ]
        
        for doc in self.db.activity_logs.aggregate(pipeline):
            print(f"   {doc['_id']} : {doc['count']} activités")
        
        print("="*60 + "\n")

def main():
    print(" LearnTrack Data Generator")
    print("="*60)
    
    generator = DataGenerator()
    
    # Q1 : Générer des activités pour 10 étudiants
    generator.generate_batch_activities(num_students=10, activities_per_student=100)
    
    # Générer des activités suspectes pour tester Q4
    generator.generate_suspicious_activities(student_id=5)
    
    # Q6 : Initialiser les scores d'engagement
    generator.initialize_engagement_scores()
    
    # Afficher les statistiques
    generator.show_statistics()
    
    print(" Génération de données terminée !")

if __name__ == "__main__":
    main()