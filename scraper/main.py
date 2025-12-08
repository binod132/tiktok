import os
import redis
from kafka import KafkaConsumer, KafkaProducer
import subprocess

# Configuration
KAFKA_BROKER = os.environ.get('KAFKA_BROKER', 'localhost:29092')
REDIS_HOST = os.environ.get('REDIS_HOST', 'redis')
REDIS_PORT = int(os.environ.get('REDIS_PORT', 6379))
STORAGE_PATH = '/app/storage'

# Connect to Redis
redis_client = redis.Redis(host=REDIS_HOST, port=REDIS_PORT, db=0)

# Kafka Consumer
consumer = KafkaConsumer(
    'tiktok_users',
    bootstrap_servers=[KAFKA_BROKER],
    auto_offset_reset='earliest',
    enable_auto_commit=True,
    group_id='tiktok_scraper'
)

# Kafka Producer
producer = KafkaProducer(bootstrap_servers=[KAFKA_BROKER])

def download_videos(username):
    """
    Downloads TikTok videos for a given username.
    """
    user_storage_path = os.path.join(STORAGE_PATH, username)
    os.makedirs(user_storage_path, exist_ok=True)

    command = [
        "tiktok-scraper",
        username,
        "--location",
        user_storage_path
    ]
    try:
        subprocess.run(command, check=True)
        print(f"Successfully downloaded videos for {username}")
        # Notify that the download is complete
        for filename in os.listdir(user_storage_path):
            if filename.endswith(".mp4"):
                video_path = os.path.join(user_storage_path, filename)
                producer.send('video_downloaded', value=video_path.encode('utf-8'))
        producer.flush()
    except subprocess.CalledProcessError as e:
        print(f"Error downloading videos for {username}: {e}")

if __name__ == '__main__':
    print("Starting TikTok scraper service...")
    for message in consumer:
        username = message.value.decode('utf-8')
        print(f"Received user to scrape: {username}")
        if not redis_client.get(username):
            download_videos(username)
            redis_client.set(username, 'downloaded')
        else:
            print(f"Already downloaded videos for {username}")
