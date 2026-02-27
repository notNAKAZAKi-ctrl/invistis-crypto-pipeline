import json
import websocket
from confluent_kafka import Producer

# Confluent Cloud Configuration
# You will need to replace these placeholders with your actual Confluent credentials
conf = {
    'bootstrap.servers': 'pkc-921jm.us-east-2.aws.confluent.cloud:9092',
    'security.protocol': 'SASL_SSL',
    'sasl.mechanisms': 'PLAIN',
    'sasl.username': 'QZCMJ6J3A7NGIZWX',
    'sasl.password': 'cflt+BBpcE2aiViLJiYZGcqk5KFi1IAFIuQFAGivP6TZ/1D9BHY5ru/QApwJr9Mw'
}

producer = Producer(conf)
topic_name = "trades_topic"

SYMBOLS = ["btcusdt", "ethusdt", "bnbusdt", "solusdt", "adausdt"]
stream = "/".join([f"{s}@trade" for s in SYMBOLS])
socket_url = f"wss://stream.binance.com:9443/stream?streams={stream}"

def delivery_report(err, msg):
    """Callback triggered once for each message produced to indicate delivery success or failure."""
    if err is not None:
        print(f"Message delivery failed: {err}")
    else:
        # Keeping this brief so it doesn't flood your terminal too badly
        print(f"Delivered to {msg.topic()} - Partition [{msg.partition()}]")

def on_message(ws, message):
    msg = json.loads(message)
    data = msg["data"]
    
    # Constructing a clean JSON payload for the Data Scientists
    payload = {
        "symbol": data["s"],
        "price": float(data["p"]),
        "quantity": float(data["q"]),
        "event_time": data["E"]
    }
    
    # Push the payload to the Confluent Kafka topic
    producer.produce(topic_name, value=json.dumps(payload), callback=delivery_report)
    producer.poll(0) # Clears the delivery callback queue

def on_open(ws):
    print("Connected to Binance. Streaming real-time data to Confluent Cloud...")

def on_error(ws, error):
    print(f"WebSocket Error: {error}")

def on_close(ws, close_status_code, close_msg):
    print("Connection closed. Flushing remaining messages to Kafka...")
    producer.flush()

if __name__ == "__main__":
    ws = websocket.WebSocketApp(
        socket_url,
        on_open=on_open,
        on_message=on_message,
        on_error=on_error,
        on_close=on_close,
    )
    ws.run_forever()