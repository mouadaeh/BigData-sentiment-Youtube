import json
import re
from pyspark.sql import SparkSession
from pyspark.sql.functions import udf, col, from_json
from pyspark.sql.types import StructType, StructField, StringType, IntegerType

# ─────────────────────────────────────────
# 1. SCHÉMA DES MESSAGES KAFKA
# ─────────────────────────────────────────

# Spark a besoin de connaître la structure du JSON qu'il va recevoir
# pour pouvoir extraire les champs correctement
comment_schema = StructType([
    StructField("comment_id",          StringType(),  True),
    StructField("video_id",            StringType(),  True),
    StructField("author",              StringType(),  True),
    StructField("text",                StringType(),  True),
    StructField("like_count",          IntegerType(), True),
    StructField("published_at",        StringType(),  True),
    StructField("ingestion_timestamp", StringType(),  True),
])


# ─────────────────────────────────────────
# 2. CACHE DU MODÈLE BERT
# ─────────────────────────────────────────

# Variable globale pour stocker le modèle chargé
# Permet de ne charger BERT qu'une seule fois par worker Spark
_sentiment_model = None

def get_model():
    """
    Charge le modèle BERT une seule fois et le garde en mémoire.
    Les appels suivants retournent directement le modèle déjà chargé.
    """
    global _sentiment_model
    if _sentiment_model is None:
        from transformers import pipeline
        _sentiment_model = pipeline(
            "text-classification",
            model="nlptown/bert-base-multilingual-uncased-sentiment",
            truncation=True,
            max_length=512
        )
    return _sentiment_model


# ─────────────────────────────────────────
# 3. FONCTIONS DE TRAITEMENT
# ─────────────────────────────────────────

def clean_text(text):
    """
    Nettoie le texte brut d'un commentaire YouTube :
    - Supprime les balises HTML
    - Supprime les URLs
    - Supprime les mentions @username
    - Normalise les espaces multiples
    """
    if not text:
        return ""
    text = re.sub(r"<[^>]+>", " ", text)
    text = re.sub(r"http\S+|www\S+", " ", text)
    text = re.sub(r"@\w+", " ", text)
    text = re.sub(r"\s+", " ", text).strip()
    return text


def analyze_sentiment(text):
    """
    Applique BERT sur le texte nettoyé et retourne le sentiment :
    - 4-5 étoiles ──> POSITIVE
    - 3 étoiles   ──> NEUTRAL
    - 1-2 étoiles ──> NEGATIVE
    """
    if not text or len(text.strip()) < 3:
        return "NEUTRAL"
    try:
        model  = get_model()
        result = model(text)[0]
        stars  = int(result["label"][0])
        if stars >= 4:
            return "POSITIVE"
        elif stars == 3:
            return "NEUTRAL"
        else:
            return "NEGATIVE"
    except Exception:
        return "NEUTRAL"


def get_sentiment_score(text):
    """
    Retourne le score de confiance BERT sous forme de string.
    Ex: "0.94" signifie que le modèle est sûr à 94%.
    """
    if not text or len(text.strip()) < 3:
        return "0.0"
    try:
        model  = get_model()
        result = model(text)[0]
        return str(round(result["score"], 4))
    except Exception:
        return "0.0"


# ─────────────────────────────────────────
# 4. DÉCLARATION DES UDF SPARK
# ─────────────────────────────────────────

# UDF = User Defined Function
# Spark applique ces fonctions Python sur chaque ligne du DataFrame
clean_text_udf        = udf(clean_text,          StringType())
analyze_sentiment_udf = udf(analyze_sentiment,   StringType())
get_score_udf         = udf(get_sentiment_score, StringType())


# ─────────────────────────────────────────
# 5. INITIALISATION DE SPARK
# ─────────────────────────────────────────

spark = SparkSession.builder \
    .appName("YouTubeSentimentAnalysis") \
    .config("spark.jars.packages",
            "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1") \
    .config("spark.sql.shuffle.partitions", "2") \
    .config("spark.driver.extraJavaOptions",
            "--add-opens=java.base/sun.nio.ch=ALL-UNNAMED "
            "--add-opens=java.base/java.nio=ALL-UNNAMED "
            "--add-opens=java.base/java.lang=ALL-UNNAMED "
            "--add-opens=java.base/java.util=ALL-UNNAMED "
            "--add-opens=java.security.jgss/sun.security.krb5=ALL-UNNAMED") \
    .config("spark.executor.extraJavaOptions",
            "--add-opens=java.base/sun.nio.ch=ALL-UNNAMED "
            "--add-opens=java.base/java.nio=ALL-UNNAMED "
            "--add-opens=java.base/java.lang=ALL-UNNAMED "
            "--add-opens=java.base/java.util=ALL-UNNAMED "
            "--add-opens=java.security.jgss/sun.security.krb5=ALL-UNNAMED") \
    .getOrCreate()

# Réduit les logs Spark pour ne voir que les erreurs critiques
spark.sparkContext.setLogLevel("ERROR")

print("✅ Spark initialisé.")


# ─────────────────────────────────────────
# 6. LECTURE DEPUIS KAFKA EN STREAMING
# ─────────────────────────────────────────

# Spark lit en continu depuis le topic Kafka
# startingOffsets='earliest' : relit depuis le début du topic
raw_stream = spark.readStream \
    .format("kafka") \
    .option("kafka.bootstrap.servers", "localhost:9092") \
    .option("subscribe", "youtube-comments-raw") \
    .option("startingOffsets", "earliest") \
    .load()

print("✅ Connexion Kafka établie, lecture du topic 'youtube-comments-raw'.")


# ─────────────────────────────────────────
# 7. TRANSFORMATION DES DONNÉES
# ─────────────────────────────────────────

# Les messages Kafka arrivent en bytes dans la colonne "value"
# cast("string") convertit les bytes en texte JSON lisible
# from_json() découpe le JSON en colonnes selon le schéma
parsed_stream = raw_stream.select(
    from_json(col("value").cast("string"), comment_schema).alias("data")
).select("data.*")

# Nettoyage du texte brut
cleaned_stream = parsed_stream.withColumn(
    "cleaned_text", clean_text_udf(col("text"))
)

# Analyse du sentiment avec BERT sur le texte nettoyé
enriched_stream = cleaned_stream \
    .withColumn("sentiment",       analyze_sentiment_udf(col("cleaned_text"))) \
    .withColumn("sentiment_score", get_score_udf(col("cleaned_text")))


# ─────────────────────────────────────────
# 8. INDEXATION DANS ELASTICSEARCH
# ─────────────────────────────────────────

def index_batch(batch_df, batch_id):
    """
    Fonction appelée par Spark à chaque micro-batch.
    Indexe chaque commentaire enrichi dans Elasticsearch.
    Utilise bulk indexing pour envoyer plusieurs documents d'un coup
    et réduire le nombre de requêtes HTTP vers Elasticsearch.
    """
    from elasticsearch import Elasticsearch
    from elasticsearch.helpers import bulk

    count = batch_df.count()
    if count == 0:
        return

    # Connexion à Elasticsearch (une connexion par batch)
    es = Elasticsearch("http://localhost:9200")

    # Conversion du DataFrame Spark en liste de dicts Python
    rows = batch_df.collect()

    # Construction des documents à indexer
    # Chaque document suit le format attendu par l'API bulk d'Elasticsearch
    actions = [
        {
            "_index": "youtube_sentiments",   # nom de l'index Elasticsearch
            "_id":    row["comment_id"],       # ID unique = comment_id YouTube (évite les doublons)
            "_source": {
                "comment_id":          row["comment_id"],
                "video_id":            row["video_id"],
                "author":              row["author"],
                "text":                row["text"],
                "cleaned_text":        row["cleaned_text"],
                "sentiment":           row["sentiment"],
                "sentiment_score":     row["sentiment_score"],
                "like_count":          row["like_count"],
                "published_at":        row["published_at"],
                "ingestion_timestamp": row["ingestion_timestamp"],
            }
        }
        for row in rows
        if row["comment_id"] is not None   # filtre les lignes vides
    ]

    # Envoi en masse vers Elasticsearch
    # bulk() est plus efficace qu'envoyer document par document
    success, failed = bulk(es, actions, raise_on_error=False)

    print(f"\n📦 Batch {batch_id} — {success} indexés ✅  |  {failed} échoués ❌")

    # Aperçu des 3 premiers pour vérification visuelle
    print("📋 Aperçu :")
    for row in rows[:3]:
        print(f"   👤 {row['author']} ── {row['sentiment']} ({row['sentiment_score']})")
        print(f"   💬 {row['text'][:60]}")
        print(f"   {'-'*50}")


# Lancement du streaming avec foreachBatch
# checkpointLocation : permet à Spark de reprendre en cas de panne
query = enriched_stream.writeStream \
    .foreachBatch(index_batch) \
    .option("checkpointLocation", "/tmp/spark_checkpoint_es") \
    .start()

print("🚀 Pipeline Spark démarré, indexation vers Elasticsearch...\n")

# Maintient le pipeline actif indéfiniment
query.awaitTermination()
