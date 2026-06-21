import streamlit as st
import pandas as pd
from elasticsearch import Elasticsearch
import plotly.express as px
import plotly.graph_objects as go
from datetime import datetime

# ─────────────────────────────────────────
# CONFIGURATION DE LA PAGE
# ─────────────────────────────────────────

st.set_page_config(
    page_title="YouTube Sentiment Dashboard",
    page_icon="🎬",
    layout="wide"
)

# ─────────────────────────────────────────
# CONNEXION ELASTICSEARCH
# ─────────────────────────────────────────

# Connexion au client Elasticsearch local
@st.cache_resource
def get_es_client():
    """
    Crée une connexion Elasticsearch mise en cache.
    @st.cache_resource évite de recréer la connexion à chaque refresh.
    """
    return Elasticsearch("http://localhost:9200")

es = get_es_client()


# ─────────────────────────────────────────
# CHARGEMENT DES DONNÉES
# ─────────────────────────────────────────

@st.cache_data(ttl=30)
def load_data(video_id_filter=None):
    """
    Charge tous les commentaires depuis Elasticsearch.
    ttl=30 : les données sont rafraîchies toutes les 30 secondes.
    video_id_filter : filtre optionnel par vidéo.
    """
    # Construction de la requête Elasticsearch
    query = {"match_all": {}}
    if video_id_filter:
        query = {"match": {"video_id": video_id_filter}}

    response = es.search(
        index="youtube_sentiments",
        body={
            "query": query,
            "size": 10000,   # récupère jusqu'à 10 000 documents
            "sort": [{"published_at": {"order": "desc"}}]
        }
    )

    # Conversion des hits Elasticsearch en DataFrame Pandas
    hits = response["hits"]["hits"]
    if not hits:
        return pd.DataFrame()

    rows = [hit["_source"] for hit in hits]
    df = pd.DataFrame(rows)

    # Conversion de published_at en datetime pour les graphes temporels
    df["published_at"] = pd.to_datetime(df["published_at"], errors="coerce")
    df["sentiment_score"] = pd.to_numeric(df["sentiment_score"], errors="coerce")

    return df


def load_video_ids():
    """
    Récupère la liste des video_id distincts présents dans Elasticsearch.
    Permet de filtrer le dashboard par vidéo.
    """
    response = es.search(
        index="youtube_sentiments",
        body={
            "size": 0,
            "aggs": {
                "videos": {
                    "terms": {"field": "video_id.keyword", "size": 100}
                }
            }
        }
    )
    buckets = response["aggregations"]["videos"]["buckets"]
    return [b["key"] for b in buckets]


# ─────────────────────────────────────────
# INTERFACE — HEADER
# ─────────────────────────────────────────

st.title("🎬 YouTube Sentiment Dashboard")
st.markdown("Analyse des sentiments des commentaires YouTube en temps réel")
st.divider()


# ─────────────────────────────────────────
# SIDEBAR — FILTRES
# ─────────────────────────────────────────

st.sidebar.title("⚙️ Filtres")

# Filtre par vidéo
video_ids = load_video_ids()
selected_video = st.sidebar.selectbox(
    "Sélectionne une vidéo",
    options=["Toutes"] + video_ids
)

# Filtre par sentiment
selected_sentiment = st.sidebar.multiselect(
    "Sentiment",
    options=["POSITIVE", "NEUTRAL", "NEGATIVE"],
    default=["POSITIVE", "NEUTRAL", "NEGATIVE"]
)

# Bouton de rafraîchissement manuel
if st.sidebar.button("🔄 Rafraîchir les données"):
    st.cache_data.clear()

st.sidebar.markdown("---")
st.sidebar.markdown("⏱️ Rafraîchissement auto toutes les 30 sec")


# ─────────────────────────────────────────
# CHARGEMENT ET FILTRAGE DES DONNÉES
# ─────────────────────────────────────────

# Chargement des données avec le filtre vidéo sélectionné
video_filter = None if selected_video == "Toutes" else selected_video
df = load_data(video_filter)

if df.empty:
    st.warning("⚠️ Aucune donnée trouvée dans Elasticsearch. Lance collector.py d'abord.")
    st.stop()

# Application du filtre sentiment
df_filtered = df[df["sentiment"].isin(selected_sentiment)]


# ─────────────────────────────────────────
# KPI CARDS — MÉTRIQUES CLÉS
# ─────────────────────────────────────────

# Calcul des métriques
total        = len(df_filtered)
nb_positive  = len(df_filtered[df_filtered["sentiment"] == "POSITIVE"])
nb_neutral   = len(df_filtered[df_filtered["sentiment"] == "NEUTRAL"])
nb_negative  = len(df_filtered[df_filtered["sentiment"] == "NEGATIVE"])
score_moyen  = df_filtered["sentiment_score"].mean()

# Affichage en 5 colonnes
col1, col2, col3, col4, col5 = st.columns(5)

col1.metric("💬 Total commentaires", total)
col2.metric("😊 Positifs",  nb_positive,  f"{nb_positive/total*100:.1f}%"  if total else "0%")
col3.metric("😐 Neutres",   nb_neutral,   f"{nb_neutral/total*100:.1f}%"   if total else "0%")
col4.metric("😞 Négatifs",  nb_negative,  f"{nb_negative/total*100:.1f}%"  if total else "0%")
col5.metric("🎯 Score moyen", f"{score_moyen:.2f}" if not pd.isna(score_moyen) else "N/A")

st.divider()


# ─────────────────────────────────────────
# LIGNE 1 — DONUT CHART + LINE CHART
# ─────────────────────────────────────────

col_left, col_right = st.columns(2)

with col_left:
    st.subheader("🍩 Distribution des sentiments")

    # Comptage par sentiment
    sentiment_counts = df_filtered["sentiment"].value_counts().reset_index()
    sentiment_counts.columns = ["sentiment", "count"]

    # Couleurs par sentiment
    color_map = {
        "POSITIVE": "#2ecc71",
        "NEUTRAL":  "#f39c12",
        "NEGATIVE": "#e74c3c"
    }

    fig_donut = px.pie(
        sentiment_counts,
        values="count",
        names="sentiment",
        hole=0.4,           # 0.4 = donut (0 = pie classique)
        color="sentiment",
        color_discrete_map=color_map
    )
    fig_donut.update_traces(textposition="inside", textinfo="percent+label")
    st.plotly_chart(fig_donut, use_container_width=True)


with col_right:
    st.subheader("📈 Évolution du sentiment dans le temps")

    # Groupement par jour et par sentiment
    df_time = df_filtered.copy()
    df_time["date"] = df_time["published_at"].dt.date
    df_time_grouped = df_time.groupby(
        ["date", "sentiment"]
    ).size().reset_index(name="count")

    fig_line = px.line(
        df_time_grouped,
        x="date",
        y="count",
        color="sentiment",
        color_discrete_map=color_map,
        markers=True
    )
    fig_line.update_layout(xaxis_title="Date", yaxis_title="Nombre de commentaires")
    st.plotly_chart(fig_line, use_container_width=True)


# ─────────────────────────────────────────
# LIGNE 2 — BAR CHART + SCORE MOYEN
# ─────────────────────────────────────────

col_bar, col_score = st.columns(2)

with col_bar:
    st.subheader("📊 Nombre de commentaires par sentiment")

    fig_bar = px.bar(
        sentiment_counts,
        x="sentiment",
        y="count",
        color="sentiment",
        color_discrete_map=color_map,
        text="count"        # affiche le nombre sur chaque barre
    )
    fig_bar.update_traces(textposition="outside")
    fig_bar.update_layout(showlegend=False)
    st.plotly_chart(fig_bar, use_container_width=True)


with col_score:
    st.subheader("🎯 Score de confiance moyen par sentiment")

    # Score moyen groupé par sentiment
    df_score = df_filtered.groupby("sentiment")["sentiment_score"].mean().reset_index()
    df_score.columns = ["sentiment", "score_moyen"]

    fig_score = px.bar(
        df_score,
        x="sentiment",
        y="score_moyen",
        color="sentiment",
        color_discrete_map=color_map,
        text=df_score["score_moyen"].round(2)
    )
    fig_score.update_traces(textposition="outside")
    fig_score.update_layout(showlegend=False, yaxis_range=[0, 1])
    st.plotly_chart(fig_score, use_container_width=True)


# ─────────────────────────────────────────
# LIGNE 3 — TABLEAU DES DERNIERS COMMENTAIRES
# ─────────────────────────────────────────

st.divider()
st.subheader("📋 Derniers commentaires analysés")

# Sélection et renommage des colonnes à afficher
df_table = df_filtered[[
    "published_at", "author", "text", "sentiment", "sentiment_score"
]].head(50).copy()

df_table.columns = ["Date", "Auteur", "Commentaire", "Sentiment", "Score"]
df_table["Date"] = df_table["Date"].dt.strftime("%Y-%m-%d %H:%M")

# Affichage avec coloration conditionnelle par sentiment
st.dataframe(
    df_table,
    use_container_width=True,
    hide_index=True,
    column_config={
        "Sentiment": st.column_config.TextColumn("Sentiment"),
        "Score":     st.column_config.ProgressColumn(
            "Score",
            min_value=0,
            max_value=1,
            format="%.2f"   # affiche la barre de progression + valeur
        )
    }
)


# ─────────────────────────────────────────
# AUTO REFRESH
# ─────────────────────────────────────────

# Rafraîchit automatiquement la page toutes les 30 secondes
st.markdown(
    """
    <script>
        setTimeout(function() { window.location.reload(); }, 30000);
    </script>
    """,
    unsafe_allow_html=True
)
