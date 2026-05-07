# Real-Time Air Quality Stream Analysis Using Kafka and Flink

## Setup Instructions

### 1. Install Dependencies
```bash
pip install -r requirements.txt
brew install kafka flink
```

### 2. Start Kafka Services
```bash
zookeeper-server-start.sh /usr/local/etc/kafka/zookeeper.properties
kafka-server-start.sh /usr/local/etc/kafka/server.properties
kafka-topics.sh --create --topic air-quality --bootstrap-server localhost:9092 --partitions 1 --replication-factor 1
```

### 3. Run Kafka Producer
```bash
python3 kafka_producer.py
```

### 4. Run Flink Consumer
```bash
./bin/flink run -py flink_consumer.py
```

### Output
- Real-time CO level alerts (`CO > 5`)
- 10-second rolling average temperature