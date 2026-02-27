import time
import json
import requests
from datetime import datetime
from confluent_kafka import Producer

# Confluent Cloud Configuration
conf = {
    'bootstrap.servers': 'pkc-921jm.us-east-2.aws.confluent.cloud:9092',
    'security.protocol': 'SASL_SSL',
    'sasl.mechanisms': 'PLAIN',
    'sasl.username': 'QZCMJ6J3A7NGIZWX',
    'sasl.password': 'cflt+BBpcE2aiViLJiYZGcqk5KFi1IAFIuQFAGivP6TZ/1D9BHY5ru/QApwJr9Mw'
}

producer = Producer(conf)
topic_name = "news_topic"

# NewsAPI Configuration
NEWS_API_KEY = "b61e2b4006ce493599bb179be55cfc89"

def delivery_report(err, msg):
    if err is not None:
        print(f"Failed to deliver news: {err}")
    else:
        print(f"News article delivered to {msg.topic()} - Partition [{msg.partition()}]")

def fetch_and_produce_news():
    url = "https://newsapi.org/v2/everything"
    params = {
        "q": '(bitcoin OR ethereum) AND (price OR trading OR market OR volatility)',
        "sources": "reuters,bloomberg,cnbc,cointelegraph,financial-times",
        "language": "en",
        "sortBy": "publishedAt",
        "pageSize": 5,
        "apiKey": NEWS_API_KEY
    }

    try:
        response = requests.get(url, params=params)
        data = response.json()

        if data.get("status") == "ok":
            articles = data.get("articles", [])
            print(f"\nFetched {len(articles)} articles at {datetime.utcnow().isoformat()}")
            
            for article in articles:
                # FIX: Ensure published_at is always a valid ISO string
                published_raw = article.get("publishedAt")
                if published_raw is None:
                    published_str = datetime.utcnow().isoformat()
                else:
                    published_str = published_raw

                payload = {
                    "title": article.get("title"),
                    "source": article.get("source", {}).get("name", "Unknown"),
                    "published_at": published_str,  # Now always valid timestamp string
                    "description": article.get("description")
                }
                
                # Push to Kafka
                producer.produce(topic_name, value=json.dumps(payload), callback=delivery_report)
                producer.poll(0)
            
            producer.flush()
        else:
            print(f"API Error: {data}")
            
    except Exception as e:
        print(f"Error fetching news: {e}")

if __name__ == "__main__":
    print("Starting News Producer... (Polling every 60 seconds)")
    while True:
        fetch_and_produce_news()
        time.sleep(60)
