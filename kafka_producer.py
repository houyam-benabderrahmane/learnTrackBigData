"""
Kafka Producer pour LearnTrack
Envoie des logs d'activité dans Kafka
"""

from kafka import KafkaProducer
from datetime import datetime
import json
import time
import random

# Configuration
KAFKA_BOOTSTRAP_SERVERS = ['localhost:9092']
KAFKA_TOPIC = 'student_activities'

# Types d'activités
ACTIVITY_TYPES = [
    "page_view", "video_watch", "quiz_attempt", "quiz_submit",
    "assignment_submit", "forum_post", "resource_download",
    "lecture_complete", "login", "logout"
]

COURSES = [
    "CS101_Python", "CS102_DataStructures", "CS201_Algorithms",
    "DB101_SQL", "DB201_NoSQL", "ML101_Introduction"
]

REGIONS = [
    "Africa_Algiers", "Europe_Paris", "Asia_Tokyo", 
    "America_New_York", "Europe_London"
]

class ActivityProducer:
    def __init__(self):
        print("🔌 Connexion à Kafka...")
        self.producer = KafkaProducer(
            bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
            value_serializer=lambda v: json.dumps(v).encode('utf-8'),
            key_serializer=lambda k: str(k).encode('utf-8')
        )
        print("✅ Connecté à Kafka")
    
    def generate_activity(self, student_id):
        """Générer une activité aléatoire"""
        activity_type = random.choice(ACTIVITY_TYPES)
        
        activity = {
            "student_id": student_id,
            "activity_type": activity_type,
            "course_id": random.choice(COURSES),
            "timestamp": datetime.now().isoformat(),
            "region": random.choice(REGIONS),
            "device": random.choice(["desktop", "mobile", "tablet"]),
            "browser": random.choice(["Chrome", "Firefox", "Safari"])
        }
        
        # Ajouter des champs spécifiques
        if activity_type == "video_watch":
            activity["duration_seconds"] = random.randint(60, 3600)
            activity["completion_percentage"] = random.randint(0, 100)
        elif activity_type in ["quiz_attempt", "quiz_submit"]:
            activity["quiz_id"] = f"quiz_{random.randint(1, 50)}"
            if activity_type == "quiz_submit":
                activity["score"] = random.randint(0, 100)
        
        return activity
    
    def send_activity(self, activity):
        """Envoyer une activité dans Kafka"""
        try:
            # Utiliser student_id comme clé pour le partitionnement
            future = self.producer.send(
                KAFKA_TOPIC,
                key=activity["student_id"],
                value=activity
            )
            
            # Attendre la confirmation
            record_metadata = future.get(timeout=10)
            
            print(f"✅ Envoyé: Student_{activity['student_id']} - "
                  f"{activity['activity_type']} - "
                  f"Partition {record_metadata.partition}")
            
            return True
        except Exception as e:
            print(f"❌ Erreur: {e}")
            return False
    
    def simulate_stream(self, num_students=10, duration_seconds=60, rate=1):
        """Simuler un stream d'activités"""
        print(f"\n{'='*60}")
        print(f"📡 Simulation de stream pendant {duration_seconds} secondes")
        print(f"   Taux: {rate} activité(s) par seconde")
        print(f"   Étudiants: {num_students}")
        print(f"{'='*60}\n")
        
        start_time = time.time()
        sent_count = 0
        
        try:
            while time.time() - start_time < duration_seconds:
                # Générer des activités pour des étudiants aléatoires
                for _ in range(rate):
                    student_id = random.randint(1, num_students)
                    activity = self.generate_activity(student_id)
                    
                    if self.send_activity(activity):
                        sent_count += 1
                
                time.sleep(1)
        
        except KeyboardInterrupt:
            print("\n⚠️  Arrêt demandé par l'utilisateur")
        
        finally:
            print(f"\n{'='*60}")
            print(f"📊 Résumé:")
            print(f"   Total envoyé: {sent_count} activités")
            print(f"   Durée: {time.time() - start_time:.2f} secondes")
            print(f"   Taux réel: {sent_count / (time.time() - start_time):.2f} msg/sec")
            print(f"{'='*60}\n")
            
            self.close()
    
    def send_batch(self, num_activities=100):
        """Envoyer un batch d'activités"""
        print(f"\n{'='*60}")
        print(f"📦 Envoi de {num_activities} activités en batch")
        print(f"{'='*60}\n")
        
        sent_count = 0
        
        for i in range(num_activities):
            student_id = random.randint(1, 10)
            activity = self.generate_activity(student_id)
            
            if self.send_activity(activity):
                sent_count += 1
            
            # Petit délai pour ne pas saturer
            if i % 10 == 0:
                time.sleep(0.1)
        
        print(f"\n✅ {sent_count}/{num_activities} activités envoyées")
        self.close()
    
    def close(self):
        """Fermer la connexion Kafka"""
        self.producer.flush()
        self.producer.close()
        print("🔌 Connexion Kafka fermée")

def main():
    import sys
    
    print("🚀 LearnTrack Kafka Producer")
    print("="*60)
    
    producer = ActivityProducer()
    
    if len(sys.argv) > 1:
        mode = sys.argv[1]
        
        if mode == "stream":
            # Mode streaming continu
            duration = int(sys.argv[2]) if len(sys.argv) > 2 else 60
            rate = int(sys.argv[3]) if len(sys.argv) > 3 else 1
            producer.simulate_stream(duration_seconds=duration, rate=rate)
        
        elif mode == "batch":
            # Mode batch
            num = int(sys.argv[2]) if len(sys.argv) > 2 else 100
            producer.send_batch(num_activities=num)
        
        else:
            print(f"Mode inconnu: {mode}")
            print("Modes disponibles: stream, batch")
    
    else:
        # Mode par défaut : batch de 50
        producer.send_batch(num_activities=50)

if __name__ == "__main__":
    
    main()