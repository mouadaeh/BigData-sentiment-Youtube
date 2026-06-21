# YouTube Sentiment Analysis Pipeline

> Plateforme Big Data locale pour collecter, analyser et visualiser en temps réel les sentiments des commentaires YouTube.

---

## Table des matières

- [Présentation](#1-présentation-du-projet)
- [Architecture](#2-architecture-globale)
- [Stack technique](#3-stack-technique)
- [Structure du projet](#4-structure-du-projet)
- [Description des composants](#5-description-des-composants)
- [Index Elasticsearch](#6-index-elasticsearch)
- [Installation](#7-prérequis-et-installation)
- [Lancement](#8-lancement-du-pipeline)
- [Performances](#9-performances-observées)
- [Limitations](#10-limitations-connues)
- [Améliorations](#11-améliorations-possibles)

---

## 1. Présentation du projet

Ce projet est une plateforme Big Data locale permettant de :
- **Collecter** en continu les commentaires d'une vidéo YouTube via l'API officielle
- **Analyser** leur sentiment en temps réel grâce au modèle NLP BERT multilingue
- **Stocker** les résultats dans Elasticsearch
- **Visualiser** les insights dans un dashboard Streamlit interactif

---

## 2. Architecture globale

```
┌─────────────────────────────────────────────────────────────────┐
│                     PIPELINE COMPLET                            │
│                                                                 │
│  YouTube API v3                                                 │
│      │                                                          │
│      ▼                                                          │
│  collector.py          ← Collecte continue (toutes les 5 min)  │
│  (Producteur Kafka)      Dédoublonnage automatique              │
│      │                                                          │
│      ▼                                                          │
│  Apache Kafka          ← Bus de messages distribué             │
│  Topic: youtube-        Découplage collecte / traitement        │
│  comments-raw           Persistance temporaire des messages     │
│      │                                                          │
│      ▼                                                          │
│  spark_processor.py    ← Structured Streaming                  │
│  (Spark + BERT)          Nettoyage texte + NLP multilingue      │
│      │                                                          │
│      ▼                                                          │
│  Elasticsearch         ← Stockage indexé persistant            │
│  Index: youtube_        Recherche full-text + agrégations       │
│  sentiments                                                     │
│      │                                                          │
│      ▼                                                          │
│  dashboard.py          ← Visualisation temps réel              │
│  (Streamlit)             Rafraîchissement auto 30 sec           │
└─────────────────────────────────────────────────────────────────┘
```

---

## 3. Stack technique

| Composant | Technologie | Version | Rôle |
|---|---|---|---|
| Collecte | Python + YouTube Data API v3 | 3.11 | Récupération des commentaires |
| Bus de messages | Apache Kafka | 7.4.0 | Découplage et persistance |
| Coordination Kafka | Zookeeper | 7.4.0 | Gestion du cluster Kafka |
| Traitement NLP | Apache Spark Structured Streaming | 3.5.1 | Traitement distribué en streaming |
| Modèle NLP | BERT multilingue (Hugging Face) | - | Classification de sentiment |
| Stockage | Elasticsearch | 8.11.0 | Indexation et recherche |
| Visualisation | Streamlit + Plotly | 1.37.0 | Dashboard interactif |
| Infrastructure | Docker + Docker Compose | - | Conteneurisation des services |

---

## 4. Structure du projet

```
youtube-sentiment/
├── .env                    ← Variables d'environnement (clé API YouTube)
├── .gitignore              ← Exclusion des fichiers sensibles
├── requirements.txt        ← Dépendances Python
├── docker-compose.yml      ← Infrastructure : Kafka + ES + Kibana
├── collector.py            ← Module de collecte continue
├── spark_processor.py      ← Pipeline Spark + BERT
├── dashboard.py            ← Dashboard Streamlit
└── consumer.py             ← (optionnel, utilisé pour les tests)
```

---

## 5. Description des composants

### 5.1 `collector.py` — Module de collecte

Responsabilités :
- Extraire l'ID vidéo depuis une URL YouTube complète
- Récupérer les métadonnées de la vidéo (titre, chaîne, nombre de commentaires)
- Paginer sur l'API YouTube (100 commentaires par page, max 5 pages par cycle)
- Publier chaque nouveau commentaire dans le topic Kafka `youtube-comments-raw`
- Dédoublonner via un ensemble `seen_comment_ids` en mémoire
- Répéter la collecte à intervalle configurable (défaut : 300 secondes)

Structure du message Kafka publié :
```json
{
  "comment_id":          "identifiant unique YouTube",
  "video_id":            "identifiant de la vidéo",
  "author":              "nom de l'auteur",
  "text":                "texte brut du commentaire",
  "like_count":          42,
  "published_at":        "2024-01-15T14:32:00Z",
  "ingestion_timestamp": "2024-01-15T14:32:05Z"
}
```

---

### 5.2 `spark_processor.py` — Pipeline de traitement NLP

Responsabilités :
- Lire en continu le topic Kafka en mode Structured Streaming
- Désérialiser les messages bytes → string → colonnes structurées
- Nettoyer le texte (HTML, URLs, mentions, espaces)
- Classifier le sentiment via BERT multilingue
- Indexer les documents enrichis dans Elasticsearch via bulk API

Pipeline de transformation :

```
bytes Kafka
    │  cast("string")
    ▼
string JSON
    │  from_json() + schéma
    ▼
DataFrame structuré
    │  clean_text_udf()
    ▼
texte nettoyé
    │  analyze_sentiment_udf() + get_score_udf()
    ▼
sentiment + score de confiance
    │  bulk() Elasticsearch
    ▼
Document indexé
```

Modèle BERT utilisé : `nlptown/bert-base-multilingual-uncased-sentiment`

Mapping des labels :
```
1-2 étoiles ──> NEGATIVE
3 étoiles   ──> NEUTRAL
4-5 étoiles ──> POSITIVE
```

---

### 5.3 `dashboard.py` — Dashboard Streamlit

Visualisations disponibles :

| Visualisation | Type | Description |
|---|---|---|
| KPI Cards | Métriques | Total, Positifs, Neutres, Négatifs, Score moyen |
| Distribution | Donut chart | Répartition en % des 3 classes de sentiment |
| Évolution temporelle | Line chart | Courbes par sentiment groupées par jour |
| Distribution absolue | Bar chart | Nombre de commentaires par sentiment |
| Score de confiance | Bar chart | Score BERT moyen par classe |
| Derniers commentaires | Table | 50 derniers commentaires avec barre de progression du score |

Fonctionnalités :
- Filtre par vidéo (selectbox)
- Filtre par sentiment (multiselect)
- Rafraîchissement automatique toutes les 30 secondes
- Rafraîchissement manuel via bouton sidebar

---

### 5.4 `docker-compose.yml` — Infrastructure

4 services conteneurisés :

```
zookeeper     ← port 2181  (coordination Kafka)
kafka         ← port 9092  (broker de messages)
elasticsearch ← port 9200  (base de données)
kibana        ← port 5601  (visualisation alternative)
```

> Volume persistant `es_data` : les données Elasticsearch survivent aux redémarrages des conteneurs.

---

## 6. Index Elasticsearch

Nom de l'index : `youtube_sentiments`

| Champ | Type | Description |
|---|---|---|
| comment_id | keyword | ID unique YouTube (clé primaire) |
| video_id | keyword | ID de la vidéo source |
| author | keyword | Nom de l'auteur |
| text | text | Texte brut original |
| cleaned_text | text | Texte après nettoyage NLP |
| sentiment | keyword | POSITIVE / NEUTRAL / NEGATIVE |
| sentiment_score | float | Score de confiance BERT (0 à 1) |
| like_count | integer | Nombre de likes du commentaire |
| published_at | date | Date de publication YouTube |
| ingestion_timestamp | date | Date de collecte par le pipeline |

---

## 7. Prérequis et installation

### Prérequis système

- Linux Ubuntu 24.04+
- Python 3.11
- Java 17 (OpenJDK)
- Docker + Docker Compose

### Installation

```bash
# Cloner le projet
git clone <repo>
cd youtube-sentiment

# Créer l'environnement virtuel
python3.11 -m venv venv
source venv/bin/activate

# Installer les dépendances
pip install google-api-python-client python-dotenv kafka-python \
            pyspark==3.5.1 transformers torch \
            elasticsearch==8.11.0 streamlit==1.37.0 plotly
```

### Configuration

Créer le fichier `.env` à la racine du projet :
```env
YOUTUBE_API_KEY=ta_clé_api_youtube_ici
```

> Pour obtenir une clé API YouTube : [Google Cloud Console](https://console.cloud.google.com) → APIs & Services → YouTube Data API v3 → Credentials

---

## 8. Lancement du pipeline

```bash
# Étape 1 — Démarrer l'infrastructure Docker
newgrp docker
docker-compose up -d

# Étape 2 — Terminal 1 : Traitement Spark + BERT
source venv/bin/activate
python3 spark_processor.py

# Étape 3 — Terminal 2 : Collecte continue YouTube
source venv/bin/activate
python3 collector.py

# Étape 4 — Terminal 3 : Dashboard
source venv/bin/activate
streamlit run dashboard.py
```

| Service | URL |
|---|---|
| Streamlit Dashboard | http://localhost:8501 |
| Kibana | http://localhost:5601 |
| Elasticsearch API | http://localhost:9200 |

### Vérifier le nombre de documents indexés

```bash
curl http://localhost:9200/youtube_sentiments/_count
```

---

## 9. Performances observées

| Métrique | Valeur |
|---|---|
| Commentaires collectés par cycle | 500 (5 pages x 100) |
| Intervalle de collecte | 300 secondes (configurable) |
| Latence bout en bout (API → Dashboard) | ~2-5 minutes |
| Quota API YouTube consommé | ~5 unités/cycle |
| Taille modèle BERT | ~669 Mo |

---

## 10. Limitations connues

- **Darija marocaine** : le modèle BERT multilingue n'est pas entraîné sur le dialecte marocain, ce qui réduit la précision sur ce type de commentaires
- **Dédoublonnage en mémoire** : le set `seen_comment_ids` est perdu au redémarrage de `collector.py`, ce qui peut causer des doublons dans Elasticsearch (gérés par l'`_id` Elasticsearch)
- **Kafka non persistant** : les topics Kafka sont perdus au `docker-compose down`, il faut relancer `collector.py` avant `spark_processor.py`
- **Scalabilité locale** : le pipeline tourne sur une seule machine, sans cluster Spark distribué

---

## 11. Améliorations possibles

```
Court terme :
├── Modèle BERT spécialisé arabe (CAMeL-Lab)
├── Volume Docker pour persister Kafka
└── Tests unitaires sur les fonctions NLP

Moyen terme :
├── Déploiement AWS (Lambda + MSK + EMR + OpenSearch)
├── Support multi-vidéos simultané
└── Alertes en temps réel (sentiment négatif > seuil)

Long terme :
└── Cluster Spark distribué sur EMR
```

---

*Documentation rédigée le 21 juin 2026 — Projet Big Data : Analyse de Sentiment YouTube*
