import os
import random
import redis
from kafka import KafkaConsumer
from tiktok_uploader.upload import upload_video

# Configuration
KAFKA_BROKER = os.environ.get('KAFKA_BROKER', 'localhost:29092')
REDIS_HOST = os.environ.get('REDIS_HOST', 'redis')
REDIS_PORT = int(os.environ.get('REDIS_PORT', 6379))
STORAGE_PATH = '/app/storage'

# Connect to Redis
redis_client = redis.Redis(host=REDIS_HOST, port=REDIS_PORT, db=0)

# Kafka Consumer
consumer = KafkaConsumer(
    'video_downloaded',
    bootstrap_servers=[KAFKA_BROKER],
    auto_offset_reset='earliest',
    enable_auto_commit=True,
    group_id='tiktok_uploader'
)

def upload(video_path, description, session_id):
    """
    Uploads a video to TikTok.
    """
    try:
        upload_video(
            filename=video_path,
            description=description,
            sessionid=session_id
        )
        print(f"Successfully uploaded video: {video_path}")
    except Exception as e:
        print(f"Error uploading video: {e}")

if __name__ == '__main__':
    print("Starting TikTok uploader service...")
    for message in consumer:
        video_path = message.value.decode('utf-8')
        print(f"Received video to upload: {video_path}")

        # Get the list of uploader accounts
        uploader_accounts = redis_client.smembers("uploader_accounts")
        if not uploader_accounts:
            print("No uploader accounts configured. Skipping upload.")
            continue

        # Select a random uploader account
        uploader_account = random.choice(list(uploader_accounts)).decode('utf-8')

        # Get the session ID for the selected uploader account
        session_id = redis_client.get(f"{uploader_account}_session_id")
        if not session_id:
            print(f"No session ID found for uploader account {uploader_account}. Skipping upload.")
            continue

        username = os.path.basename(os.path.dirname(video_path))
        description = f"Video from {username}"
        upload(video_path, description, session_id.decode('utf-8'))
