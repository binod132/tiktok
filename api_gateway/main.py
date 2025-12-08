import os
import redis
from fastapi import FastAPI
from kafka import KafkaProducer

# Configuration
KAFKA_BROKER = os.environ.get('KAFKA_BROKER', 'localhost:29092')
REDIS_HOST = os.environ.get('REDIS_HOST', 'redis')
REDIS_PORT = int(os.environ.get('REDIS_PORT', 6379))

# Connect to Redis
redis_client = redis.Redis(host=REDIS_HOST, port=REDIS_PORT, db=0)

# Kafka Producer
producer = KafkaProducer(bootstrap_servers=[KAFKA_BROKER])

app = FastAPI()

@app.post("/scrape")
async def scrape_users(usernames: str):
    """
    Triggers the scraping of a TikTok user's videos.
    """
    for username in usernames.split(','):
        producer.send('tiktok_users', value=username.strip().encode('utf-8'))
    producer.flush()
    return {"message": f"Scraping jobs for {usernames} have been queued."}


@app.post("/session")
async def set_session_id(username: str, session_id: str):
    """
    Sets the TikTok session ID for a given username.
    """
    redis_client.set(f"{username}_session_id", session_id)
    return {"message": f"Session ID for {username} has been set."}


@app.post("/uploader")
async def add_uploader_account(username: str):
    """
    Adds a TikTok account to the list of uploader accounts.
    """
    redis_client.sadd("uploader_accounts", username)
    return {"message": f"Uploader account {username} has been added."}


@app.get("/uploaders")
async def get_uploader_accounts():
    """
    Gets the list of uploader accounts.
    """
    accounts = redis_client.smembers("uploader_accounts")
    return {"accounts": [account.decode("utf-8") for account in accounts]}


@app.get("/")
async def read_root():
    return {"message": "API Gateway is running."}
