import json
from kafka import KafkaProducer
import time

# Создаем Kafka producer
producer = KafkaProducer(
    bootstrap_servers=['localhost:9092'],
    value_serializer=lambda v: json.dumps(v).encode('utf-8')
)

# Тестовые сообщения
messages = [
    {
        "transaction_id": "T100002",
        "timestamp": "2023-08-22T11:30:00.000000",
        "sender_account": "ACC999999",
        "receiver_account": "ACC888888",
        "transaction_type": "transfer",
        "merchant_category": "retail",
        "location": "Moscow",
        "device_used": "mobile",
        "payment_channel": "card",
        "ip_address": "192.168.1.100",
        "device_hash": "ABCDEF12"
    },
    {
        "transaction_id": "T100003",
        "timestamp": "2023-08-22T12:45:30.123456",
        "sender_account": "ACC111111",
        "receiver_account": None,
        "transaction_type": "withdrawal",
        "merchant_category": "utilities",
        "location": "Saint Petersburg",
        "device_used": "web",
        "payment_channel": "online",
        "ip_address": None,
        "device_hash": "12345678"
    }
]

# Отправляем сообщения
for message in messages:
    producer.send('transactions', message)
    print(f"Sent: {message}")

# Ждем немного и закрываем producer
producer.flush()
producer.close()

print("All messages sent!")