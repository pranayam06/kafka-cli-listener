import argparse
from kafka import KafkaConsumer
import json

def try_decode(message):
    try:
        return json.loads(message.decode('utf-8'))
    except:
        try:
            return message.decode('utf-8')
        except:
            return message

def listen(topic, bootstrap_servers, group_id):
    try:
        consumer = KafkaConsumer(
            topic,
            bootstrap_servers=bootstrap_servers,
            group_id=group_id,
            auto_offset_reset='earliest',
            enable_auto_commit=True,
            value_deserializer=lambda m: try_decode(m),
        )
        print(f"Listening to '{topic}' on {bootstrap_servers} (group: {group_id})")
        print("Press Ctrl+C to exit.\n")

        for message in consumer:
            print(f"[{message.partition}:{message.offset}] {message.value}")

    except KeyboardInterrupt:
        print("\nExiting.")
    except Exception as e:
        print(f"Error: {e}")

if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Simple Kafka CLI Listener")
    parser.add_argument("topic", help="Kafka topic name")
    parser.add_argument("--bootstrap", default="localhost:9092", help="Kafka bootstrap servers (default: localhost:9092)")
    parser.add_argument("--group", default="cli-listener", help="Consumer group ID (default: cli-listener)")
    args = parser.parse_args()

    listen(args.topic, args.bootstrap, args.group)
