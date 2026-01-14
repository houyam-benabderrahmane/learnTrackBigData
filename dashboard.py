"""
Dashboard de visualisation pour LearnTrack
Interface interactive avec Streamlit
"""

import streamlit as st
import pandas as pd
import plotly.express as px
import plotly.graph_objects as go
from pymongo import MongoClient
from datetime import datetime, timedelta
import numpy as np

# Configuration MongoDB
# MONGO_URI = "mongodb://admin:admin123@localhost:27017/"
# DB_NAME = "learntrackHK"
import os
from dotenv import load_dotenv
load_dotenv()
# MONGO_URI = "mongodb://admin:admin123@localhost:27017/"
# MONGO_URI = "mongodb://learntrack_user:learntrack_pass@localhost:27017/learntrackHK?authSource=learntrackHK"
MONGO_URI = os.getenv("MONGO_URI", "mongodb://localhost:27017")
DB_NAME = os.getenv("DB_NAME", "learntrackHK")

# Configuration de la page
st.set_page_config(
    page_title="LearnTrack Analytics Dashboard",
    page_icon="📊",
    layout="wide",
    initial_sidebar_state="expanded"
)

class DashboardData:
    def __init__(self):
        self.client = MongoClient(MONGO_URI)
        self.db = self.client[DB_NAME]
    
    def get_activity_logs(self, days=30):
        """Récupérer les logs d'activité"""
        cutoff = datetime.now() - timedelta(days=days)
        logs = list(self.db.activity_logs.find(
            {"timestamp": {"$gte": cutoff}}
        ).sort("timestamp", -1))
        return pd.DataFrame(logs) if logs else pd.DataFrame()
    
    def get_student_profiles(self):
        """Récupérer les profils étudiants"""
        profiles = list(self.db.student_profiles.find())
        return pd.DataFrame(profiles) if profiles else pd.DataFrame()
    
    def get_engagement_scores(self):
        """Récupérer les scores d'engagement"""
        scores = list(self.db.engagement_scores.find().sort("score", -1))
        return pd.DataFrame(scores) if scores else pd.DataFrame()
    
    def get_region_alerts(self, days=7):
        """Récupérer les alertes multi-régions"""
        cutoff = datetime.now() - timedelta(days=days)
        alerts = list(self.db.region_alerts.find(
            {"detected_at": {"$gte": cutoff}}
        ).sort("detected_at", -1))
        return pd.DataFrame(alerts) if alerts else pd.DataFrame()
    
    def get_daily_reports(self, days=7):
        """Récupérer les rapports quotidiens"""
        cutoff = datetime.now() - timedelta(days=days)
        reports = list(self.db.daily_reports.find(
            {"generated_at": {"$gte": cutoff}}
        ).sort("generated_at", -1))
        return pd.DataFrame(reports) if reports else pd.DataFrame()
    
    def get_statistics(self):
        """Récupérer les statistiques globales"""
        stats = {
            "total_students": self.db.student_profiles.count_documents({}),
            "total_activities": self.db.activity_logs.count_documents({}),
            "total_courses": len(self.db.activity_logs.distinct("course_id")),
            "total_alerts": self.db.region_alerts.count_documents({})
        }
        return stats

def main():
    # Header
    st.title("📊 LearnTrack Analytics Dashboard")
    st.markdown("### Plateforme d'analyse pour cours en ligne")
    st.markdown("---")
    
    # Initialiser les données
    data = DashboardData()
    
    # Sidebar pour les filtres
    with st.sidebar:
        st.header("⚙️ Filtres & Options")
        
        time_range = st.selectbox(
            "Période d'analyse",
            ["7 derniers jours", "30 derniers jours", "90 derniers jours", "Tout"],
            index=1
        )
        
        days_map = {
            "7 derniers jours": 7,
            "30 derniers jours": 30,
            "90 derniers jours": 90,
            "Tout": 365
        }
        days = days_map[time_range]
        
        st.markdown("---")
        refresh_btn = st.button("🔄 Rafraîchir les données")
        
        st.markdown("---")
        st.markdown("### 📚 Navigation")
        page = st.radio(
            "Choisir une vue",
            ["Vue d'ensemble", "Activités Étudiants", "Scores d'Engagement", 
             "Alertes Sécurité", "Rapports Cours"]
        )
    
    # ===== VUE D'ENSEMBLE =====
    if page == "Vue d'ensemble":
        st.header(" Vue d'ensemble")
        
        # KPIs
        stats = data.get_statistics()
        col1, col2, col3, col4 = st.columns(4)
        
        with col1:
            st.metric(" Étudiants", stats["total_students"])
        with col2:
            st.metric(" Activités", f"{stats['total_activities']:,}")
        with col3:
            st.metric(" Cours", stats["total_courses"])
        with col4:
            st.metric(" Alertes", stats["total_alerts"])
        
        st.markdown("---")
        
        # Graphiques
        col1, col2 = st.columns(2)
        
        with col1:
            st.subheader(" Activités par type")
            df_activities = data.get_activity_logs(days)
            
            if not df_activities.empty:
                activity_counts = df_activities["activity_type"].value_counts()
                fig = px.pie(
                    values=activity_counts.values,
                    names=activity_counts.index,
                    title="Distribution des types d'activité"
                )
                st.plotly_chart(fig, use_container_width=True)
            else:
                st.info("Aucune donnée disponible")
        
        with col2:
            st.subheader(" Activités par cours")
            
            if not df_activities.empty:
                course_counts = df_activities["course_id"].value_counts().head(10)
                fig = px.bar(
                    x=course_counts.index,
                    y=course_counts.values,
                    labels={"x": "Cours", "y": "Nombre d'activités"},
                    title="Top 10 cours par activité"
                )
                fig.update_layout(xaxis_tickangle=-45)
                st.plotly_chart(fig, use_container_width=True)
        
        # Timeline des activités
        st.subheader(" Timeline des activités")
        
        if not df_activities.empty:
            df_activities["date"] = pd.to_datetime(df_activities["timestamp"]).dt.date
            daily_activities = df_activities.groupby("date").size().reset_index(name="count")
            
            fig = px.line(
                daily_activities,
                x="date",
                y="count",
                title="Nombre d'activités par jour",
                markers=True
            )
            st.plotly_chart(fig, use_container_width=True)
    
    # ===== ACTIVITÉS ÉTUDIANTS =====
    elif page == "Activités Étudiants":
        st.header("👥 Activités des Étudiants (Q2)")
        
        # Sélection d'un étudiant
        profiles = data.get_student_profiles()
        
        if not profiles.empty:
            student_ids = sorted(profiles["student_id"].tolist())
            selected_student = st.selectbox("Choisir un étudiant", student_ids)
            
            # Informations du profil
            profile = profiles[profiles["student_id"] == selected_student].iloc[0]
            
            col1, col2, col3 = st.columns(3)
            with col1:
                st.metric("Nom", profile.get("name", "N/A"))
            with col2:
                st.metric("Email", profile.get("email", "N/A"))
            with col3:
                progress = profile.get("progress", {})
                st.metric("Cours complétés", progress.get("courses_completed", 0))
            
            st.markdown("---")
            
            # Dernières activités (Q2)
            df_activities = data.get_activity_logs(days)
            student_activities = df_activities[df_activities["student_id"] == selected_student]
            
            if not student_activities.empty:
                st.subheader(f" Dernières 20 activités")
                
                # Tableau des activités
                display_df = student_activities.head(20)[
                    ["timestamp", "activity_type", "course_id", "region"]
                ].copy()
                display_df["timestamp"] = pd.to_datetime(display_df["timestamp"]).dt.strftime("%Y-%m-%d %H:%M:%S")
                st.dataframe(display_df, use_container_width=True)
                
                # Statistiques
                col1, col2 = st.columns(2)
                
                with col1:
                    st.subheader(" Types d'activités")
                    type_counts = student_activities["activity_type"].value_counts()
                    fig = px.bar(
                        x=type_counts.index,
                        y=type_counts.values,
                        labels={"x": "Type", "y": "Nombre"}
                    )
                    st.plotly_chart(fig, use_container_width=True)
                
                with col2:
                    st.subheader(" Régions d'accès")
                    region_counts = student_activities["region"].value_counts()
                    fig = px.pie(
                        values=region_counts.values,
                        names=region_counts.index
                    )
                    st.plotly_chart(fig, use_container_width=True)
            else:
                st.info("Aucune activité trouvée pour cet étudiant")
        else:
            st.warning("Aucun profil étudiant trouvé")
    
    # ===== SCORES D'ENGAGEMENT =====
    elif page == "Scores d'Engagement":
        st.header(" Scores d'Engagement (Q6)")
        
        df_scores = data.get_engagement_scores()
        
        if not df_scores.empty:
            # Top étudiants
            st.subheader("🏆 Top 10 étudiants par score")
            
            top_10 = df_scores.head(10)
            fig = px.bar(
                top_10,
                x="student_id",
                y="score",
                title="Scores d'engagement",
                labels={"student_id": "Étudiant", "score": "Score (/100)"},
                color="score",
                color_continuous_scale="viridis"
            )
            st.plotly_chart(fig, use_container_width=True)
            
            # Distribution des scores
            col1, col2 = st.columns(2)
            
            with col1:
                st.subheader(" Distribution des scores")
                fig = px.histogram(
                    df_scores,
                    x="score",
                    nbins=20,
                    title="Répartition des scores"
                )
                st.plotly_chart(fig, use_container_width=True)
            
            with col2:
                st.subheader(" Score vs Activités")
                fig = px.scatter(
                    df_scores,
                    x="activities_count",
                    y="score",
                    title="Corrélation activités/score",
                    labels={"activities_count": "Nombre d'activités", "score": "Score"}
                )
                st.plotly_chart(fig, use_container_width=True)
            
            # Tableau détaillé
            st.subheader(" Tableau détaillé")
            display_scores = df_scores[["student_id", "score", "activities_count", "last_activity"]].copy()
            display_scores["last_activity"] = pd.to_datetime(display_scores["last_activity"]).dt.strftime("%Y-%m-%d %H:%M")
            st.dataframe(display_scores, use_container_width=True)
        else:
            st.info("Aucun score d'engagement calculé")
    
    # ===== ALERTES SÉCURITÉ =====
    elif page == "Alertes Sécurité":
        st.header(" Alertes Multi-Régions (Q4)")
        
        df_alerts = data.get_region_alerts(days=7)
        
        if not df_alerts.empty:
            st.error(f" {len(df_alerts)} alerte(s) détectée(s) !")
            
            # Tableau des alertes
            st.subheader(" Alertes récentes")
            display_alerts = df_alerts[[
                "student_id", "region1", "region2", "time_diff_minutes", "detected_at"
            ]].copy()
            display_alerts["detected_at"] = pd.to_datetime(display_alerts["detected_at"]).dt.strftime("%Y-%m-%d %H:%M")
            st.dataframe(display_alerts, use_container_width=True)
            
            # Statistiques
            col1, col2 = st.columns(2)
            
            with col1:
                st.subheader(" Étudiants suspects")
                student_counts = df_alerts["student_id"].value_counts()
                fig = px.bar(
                    x=student_counts.index,
                    y=student_counts.values,
                    labels={"x": "Étudiant", "y": "Nombre d'alertes"}
                )
                st.plotly_chart(fig, use_container_width=True)
            
            with col2:
                st.subheader(" Délais détectés")
                fig = px.histogram(
                    df_alerts,
                    x="time_diff_minutes",
                    nbins=20,
                    title="Distribution des délais (minutes)"
                )
                st.plotly_chart(fig, use_container_width=True)
        else:
            st.success(" Aucune alerte détectée - Tout est normal !")
    
    # ===== RAPPORTS COURS =====
    elif page == "Rapports Cours":
        st.header("📚 Rapports d'Engagement par Cours (Q5)")
        
        df_activities = data.get_activity_logs(days)
        
        if not df_activities.empty:
            # Agrégation par cours
            course_stats = df_activities.groupby("course_id").agg({
                "student_id": "nunique",
                "activity_type": "count"
            }).reset_index()
            course_stats.columns = ["course_id", "unique_students", "total_activities"]
            course_stats = course_stats.sort_values("total_activities", ascending=False)
            
            # Vue globale
            st.subheader(" Vue d'ensemble des cours")
            
            col1, col2 = st.columns(2)
            
            with col1:
                fig = px.bar(
                    course_stats.head(10),
                    x="course_id",
                    y="total_activities",
                    title="Top 10 cours par activités",
                    labels={"course_id": "Cours", "total_activities": "Activités"}
                )
                fig.update_layout(xaxis_tickangle=-45)
                st.plotly_chart(fig, use_container_width=True)
            
            with col2:
                fig = px.bar(
                    course_stats.head(10),
                    x="course_id",
                    y="unique_students",
                    title="Top 10 cours par étudiants actifs",
                    labels={"course_id": "Cours", "unique_students": "Étudiants"}
                )
                fig.update_layout(xaxis_tickangle=-45)
                st.plotly_chart(fig, use_container_width=True)
            
            # Tableau détaillé
            st.subheader(" Détails par cours")
            st.dataframe(course_stats, use_container_width=True)
            
            # Analyse temporelle
            st.subheader(" Évolution dans le temps")
            df_activities["date"] = pd.to_datetime(df_activities["timestamp"]).dt.date
            daily_course = df_activities.groupby(["date", "course_id"]).size().reset_index(name="activities")
            
            # Top 5 cours
            top_courses = course_stats.head(5)["course_id"].tolist()
            daily_course_filtered = daily_course[daily_course["course_id"].isin(top_courses)]
            
            fig = px.line(
                daily_course_filtered,
                x="date",
                y="activities",
                color="course_id",
                title="Évolution des activités (Top 5 cours)",
                markers=True
            )
            st.plotly_chart(fig, use_container_width=True)
        else:
            st.info("Aucune donnée disponible")

    # Footer
    st.markdown("---")
    st.markdown("**LearnTrack Analytics** | M2 ILSI - Big Data Project 2025-2026")

if __name__ == "__main__":
    main()


