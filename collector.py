import os
import json
import time
from datetime import datetime
from urllib.parse import urlparse, parse_qs
from dotenv import load_dotenv
from googleapiclient.discovery import build
from kafka import KafkaProducer

# Chargement des variables d'environnement depuis .env
load_dotenv()

API_KEY = os.getenv("YOUTUBE_API_KEY")

# Initialisation du client YouTube
youtube = build("youtube", "v3", developerKey=API_KEY)

# Initialisation du producteur Kafka
# value_serializer : convertit le dict Python en bytes JSON avant envoi
producer = KafkaProducer(
    bootstrap_servers="localhost:9092",
    value_serializer=lambda v: json.dumps(v, ensure_ascii=False).encode("utf-8")
)

# Nom du topic Kafka
TOPIC = "youtube-comments-raw"

# Intervalle de collecte en secondes (5 minutes par défaut)
INTERVAL_SECONDS = 300

# Ensemble des comment_id déjà envoyés dans Kafka
# Permet d'éviter les doublons entre deux cycles de collecte
seen_comment_ids = set()


def extract_video_id(input_str: str) -> str:
    """Extrait l'ID vidéo depuis une URL complète ou retourne l'ID brut."""
    input_str = input_str.strip()
    if "youtube.com/watch" in input_str:
        parsed = urlparse(input_str)
        return parse_qs(parsed.query)["v"][0]
    if "youtu.be/" in input_str:
        return input_str.split("youtu.be/")[1].split("?")[0]
    return input_str


def get_video_info(video_id: str) -> dict:
    """Récupère les métadonnées de la vidéo (titre, chaîne, nb commentaires)."""
    response = youtube.videos().list(
        part="snippet,statistics",
        id=video_id
    ).execute()

    if not response["items"]:
        raise ValueError(f"Vidéo introuvable : {video_id}")

    snippet = response["items"][0]["snippet"]
    stats   = response["items"][0]["statistics"]

    return {
        "video_id":       video_id,
        "title":          snippet["title"],
        "channel":        snippet["channelTitle"],
        "published_at":   snippet["publishedAt"],
        "total_comments": stats.get("commentCount", "N/A")
    }


def fetch_and_publish(video_id: str, max_pages: int = 5) -> int:
    """
    Collecte les commentaires et publie uniquement les nouveaux dans Kafka.
    Les commentaires déjà vus (seen_comment_ids) sont ignorés.
    Retourne le nombre de nouveaux commentaires publiés.
    """
    global seen_comment_ids
    next_page_token = None
    page            = 0
    new_count       = 0

    while page < max_pages:
        response = youtube.commentThreads().list(
            part="snippet",
            videoId=video_id,
            maxResults=100,
            order="time",
            pageToken=next_page_token
        ).execute()

        for item in response["items"]:
            comment_id = item["id"]

            # Ignore les commentaires déjà envoyés dans Kafka
            if comment_id in seen_comment_ids:
                continue

            top_comment = item["snippet"]["topLevelComment"]["snippet"]

            message = {
                "comment_id":          comment_id,
                "video_id":            video_id,
                "author":              top_comment["authorDisplayName"],
                "text":                top_comment["textDisplay"],
                "like_count":          top_comment["likeCount"],
                "published_at":        top_comment["publishedAt"],
                "ingestion_timestamp": datetime.utcnow().isoformat() + "Z"
            }

            # Publication dans Kafka
            producer.send(TOPIC, value=message)

            # Marque ce commentaire comme déjà envoyé
            seen_comment_ids.add(comment_id)
            new_count += 1

        next_page_token = response.get("nextPageToken")
        page += 1

        if not next_page_token:
            break

        time.sleep(0.5)

    # Garantit que tous les messages sont bien envoyés avant de continuer
    producer.flush()
    return new_count


def run_continuous(video_id: str, interval: int = INTERVAL_SECONDS):
    """
    Boucle infinie de collecte :
    - Collecte les nouveaux commentaires
    - Attend X secondes
    - Recommence
    S'arrête uniquement avec Ctrl+C.
    """
    print(f"\n🔍 Récupération des informations de la vidéo...")
    info = get_video_info(video_id)
    print(f"  Titre   : {info['title']}")
    print(f"  Chaîne  : {info['channel']}")
    print(f"  Commentaires totaux : {info['total_comments']}")
    print(f"\n⏱️  Collecte toutes les {interval} secondes. (Ctrl+C pour arrêter)\n")

    cycle = 0

    while True:
        cycle += 1
        now = datetime.utcnow().strftime("%H:%M:%S")
        print(f"{'='*50}")
        print(f"🔄 Cycle {cycle} — {now}")

        try:
            new_count = fetch_and_publish(video_id)

            if new_count > 0:
                print(f"  ✅ {new_count} nouveaux commentaires envoyés dans Kafka")
                print(f"  📦 Total commentaires vus : {len(seen_comment_ids)}")
            else:
                print(f"  ℹ️  Aucun nouveau commentaire depuis le dernier cycle")

        except Exception as e:
            # En cas d'erreur API, on log et on continue sans planter
            print(f"  ⚠️  Erreur lors de la collecte : {e}")

        print(f"  ⏳ Prochain cycle dans {interval} secondes...\n")

        # Attend X secondes avant le prochain cycle
        time.sleep(interval)


if __name__ == "__main__":
    raw      = input("\n🎬 Entre l'URL ou l'ID de la vidéo YouTube : ").strip()
    video_id = extract_video_id(raw)
    print(f"  🔎 ID extrait : {video_id}")

    # Intervalle configurable
    interval_input = input(f"⏱️  Intervalle de collecte en secondes (défaut: {INTERVAL_SECONDS}) : ").strip()
    interval = int(interval_input) if interval_input.isdigit() else INTERVAL_SECONDS

    run_continuous(video_id, interval)
