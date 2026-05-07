from pyflink.datastream import StreamExecutionEnvironment
from pyflink.datastream.connectors.kafka import KafkaSource, KafkaOffsetsInitializer
from pyflink.datastream.window import TumblingProcessingTimeWindows
from pyflink.common.watermark_strategy import WatermarkStrategy
from pyflink.common.serialization import SimpleStringSchema
from pyflink.common.time import Time
import json

# 1️⃣ Initialize environment
env = StreamExecutionEnvironment.get_execution_environment()

# 2️⃣ Define Kafka source (Flink 2.x API)
source = (
    KafkaSource.builder()
    .set_bootstrap_servers("localhost:9092")
    .set_topics("air-quality")
    .set_group_id("flink-group")
    .set_starting_offsets(KafkaOffsetsInitializer.earliest())
    .set_value_only_deserializer(SimpleStringSchema())
    .build()
)

# ✅ Use explicit no-watermark strategy (required in Flink 2.x)
watermark_strategy = WatermarkStrategy.no_watermarks()

# 3️⃣ Add the source
stream = env.from_source(source, watermark_strategy, "KafkaSource")

# 4️⃣ Parse JSON safely
def parse_json(value):
    try:
        data = json.loads(value)
        return (
            data.get("timestamp", "unknown"),
            float(data.get("CO", 0)),
            float(data.get("Benzene", 0)),
            float(data.get("Temperature", 0)),
            float(data.get("Humidity", 0))
        )
    except Exception as e:
        print("Error parsing:", e)
        return ("error", 0.0, 0.0, 0.0, 0.0)

parsed = stream.map(parse_json)

# 5️⃣ Filter high CO levels and compute 10s average temperature
high_co = parsed.filter(lambda x: x[1] > 5.0)
avg_temp = (
    parsed
    .map(lambda x: ("Temperature", x[3]))
    .key_by(lambda x: x[0])
    .window(TumblingProcessingTimeWindows.of(Time.seconds(10)))
    .reduce(lambda a, b: (a[0], (a[1] + b[1]) / 2))
)

# 6️⃣ Output to console
high_co.print()
avg_temp.print()

# 7️⃣ Execute job
env.execute("Flink 2.1 Air Quality Stream Processing")

