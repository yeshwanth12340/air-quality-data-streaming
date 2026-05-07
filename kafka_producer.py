from kafka import KafkaProducer
import pandas as pd
import time, json

producer = KafkaProducer(
    bootstrap_servers=['localhost:9092'],
    value_serializer=lambda v: json.dumps(v).encode('utf-8')
)

df = pd.read_csv("air_quality_cleaned.csv")

for _, row in df.iterrows():
    data = {
        "timestamp": row["timestamp"],
        "CO": row["CO"],
        "Benzene": row["Benzene"],
        "Temperature": row["Temperature"],
        "Humidity": row["Humidity"]
    }
    producer.send("air-quality", data)
    print(f"Sent: {data}")
    time.sleep(1)