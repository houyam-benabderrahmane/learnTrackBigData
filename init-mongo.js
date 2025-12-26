// Initialisation de la base de données LearnTrack
db = db.getSiblingDB('learntrackHK');

// Créer un utilisateur spécifique pour learntrackHK
db.createUser({
  user: "learntrack_user",
  pwd: "learntrack123",
  roles: [
    { role: "readWrite", db: "learntrackHK" }
  ]
});

// Création de la collection pour les logs d'activité
db.createCollection('activity_logs');

// Index pour optimiser Q2 (retrieve last 20 activities)
db.activity_logs.createIndex({ "student_id": 1, "timestamp": -1 });

// Index pour Q4 (détection multi-régions)
db.activity_logs.createIndex({ "student_id": 1, "region": 1, "timestamp": -1 });

// Index pour Q5 (rapports par cours)
db.activity_logs.createIndex({ "course_id": 1, "timestamp": -1 });

// Création de la collection pour les profils étudiants
db.createCollection('student_profiles');

// Index sur student_id pour accès rapide
db.student_profiles.createIndex({ "student_id": 1 }, { unique: true });

// Création de la collection pour les scores d'engagement
db.createCollection('engagement_scores');

// Index pour Q6
db.engagement_scores.createIndex({ "student_id": 1 }, { unique: true });
db.engagement_scores.createIndex({ "score": -1 });

// Création de la collection pour les rapports quotidiens
db.createCollection('daily_reports');

// Index pour les rapports
db.daily_reports.createIndex({ "course_id": 1, "date": -1 });

// Création de la collection pour les alertes multi-régions
db.createCollection('region_alerts');

// Index pour les alertes
db.region_alerts.createIndex({ "student_id": 1, "timestamp": -1 });

print(' Base de données LearnTrack initialisée avec succès !');
print(' Utilisateur learntrack_user créé');
print(' Collections créées : activity_logs, student_profiles, engagement_scores, daily_reports, region_alerts');
print(' Index créés pour optimiser les performances');