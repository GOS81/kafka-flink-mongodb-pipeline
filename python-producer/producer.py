from kafka import KafkaProducer
import json
import time
import random
from datetime import datetime

producer = KafkaProducer(
    bootstrap_servers=['my-cluster-kafka-bootstrap.kafka.svc.cluster.local:9092'],
    value_serializer=lambda v: json.dumps(v).encode('utf-8')
)

print("Kafka Producer started. Sending messages to 'test-topic'...")

message_id = 0
while True:
    message = {
        'id': message_id,
        'timestamp': datetime.now().isoformat(),
        'value': random.uniform(0, 100),
        'status': random.choice(['active', 'inactive', 'pending'])
    }
    
    producer.send('test-topic', message)
    print(f"Sent message {message_id}: {message}")
    
    message_id += 1
    time.sleep(2)  # Відправляємо повідомлення кожні 2 секунди
