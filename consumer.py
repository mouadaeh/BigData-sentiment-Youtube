import json
from kafka import KafkaConsumer

# Consommateur Kafka qui lit le topic youtube-comments-raw
# auto_offset_reset='earliest' : relit depuis le début du topic
consumer = KafkaConsumer(
    "youtube-comments-raw",
    bootstrap_servers="localhost:9092",
    auto_offset_reset="earliest",
    value_deserializer=lambda m: json.loads(m.decode("utf-8"))
)

print("👂 En écoute sur le topic 'youtube-comments-raw'...\n")

# Lecture en continu des messages du topic
for message in consumer:
    comment = message.value
    print(f"[{comment['published_at']}] {comment['author']}")
    print(f"  💬 {comment['text'][:100]}")
    print(f"  👍 {comment['like_count']} likes")
    print("-" * 60)
