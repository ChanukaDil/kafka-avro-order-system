# Kafka Order Processing System

A comprehensive Kafka-based order processing system with Avro serialization, real-time aggregation, retry logic, and Dead Letter Queue (DLQ).

## 🏗️ Architecture

- **Producer**: Generates random orders every 3 seconds
- **Main Consumer**: Processes orders and calculates running average prices
- **Retry Consumer**: Handles temporary failures with exponential backoff
- **DLQ Consumer**: Processes permanently failed messages
- **Aggregation Service**: Maintains real-time price statistics

## 📋 Prerequisites

- Java 17+
- Maven 3.6+
- Docker & Docker Compose
- IntelliJ IDEA (recommended)

## 🚀 Setup Instructions

### Step 1: Start Kafka Infrastructure
```bash
cd docker
docker-compose up -d
```

**Services Started:**
- Zookeeper: `localhost:2181`
- Kafka: `localhost:9092`
- Schema Registry: `localhost:8081`
- Kafka UI: `http://localhost:8080`

### Step 2: Generate Avro Classes
```bash
mvn clean compile
```

This will generate the `Order` class from `order.avsc` schema.

### Step 3: Run the Application

**Option 1: From IntelliJ**
- Right-click on `KafkaOrderSystemApplication.java`
- Select "Run"

**Option 2: From Maven**
```bash
mvn spring-boot:run
```

## 📊 Monitoring

### Kafka UI
Access at `http://localhost:8080` to view:
- Topics and messages
- Consumer groups
- Schema registry

### Application Logs
Monitor console for:
- Order generation
- Processing success/failures
- Running averages
- Retry attempts
- DLQ entries

## 🔍 Testing the System

### Verify Topic Creation
```bash
docker exec -it kafka kafka-topics --bootstrap-server localhost:9092 --list
```

Expected topics:
- `orders-topic`
- `orders-retry-topic`
- `orders-dlq-topic`

### Check Consumer Groups
```bash
docker exec -it kafka kafka-consumer-groups --bootstrap-server localhost:9092 --list
```

### View Messages
```bash
docker exec -it kafka kafka-console-consumer \
  --bootstrap-server localhost:9092 \
  --topic orders-topic \
  --from-beginning
```

## 📈 Features Demonstrated

### 1. Avro Serialization ✅
- Schema defined in `order.avsc`
- Automatic code generation
- Schema Registry integration

### 2. Real-time Aggregation ✅
- Running average of all orders
- Per-product price aggregation
- Thread-safe calculations

### 3. Retry Logic ✅
- Automatic retry for failures
- Exponential backoff (2s × retry count)
- Maximum 3 retry attempts

### 4. Dead Letter Queue ✅
- Captures permanently failed messages
- Logs to file for audit
- Separate consumer for DLQ

## 🎯 Key Components

| Component | Description |
|-----------|-------------|
| **OrderGenerator** | Produces random orders every 3 seconds |
| **OrderProducer** | Sends messages to Kafka topics |
| **OrderConsumer** | Main processing with 20% simulated failure |
| **OrderRetryConsumer** | Handles retries with 10% failure rate |
| **AggregationService** | Calculates running averages |
| **RetryHandler** | Tracks retry attempts per order |

## 🛠️ Configuration

Edit `application.yml` to customize:
- Kafka bootstrap servers
- Consumer group IDs
- Retry attempts
- Backoff intervals
- Topic names

## 📦 Project Structure
```
kafka-order-system/
├── docker/                    # Docker Compose setup
├── src/main/
│   ├── java/
│   │   └── com/assignment/kafka/
│   │       ├── config/       # Kafka configurations
│   │       ├── producer/     # Message producers
│   │       ├── consumer/     # Message consumers
│   │       ├── service/      # Business logic
│   │       └── dto/          # Data transfer objects
│   └── resources/
│       ├── avro/             # Avro schemas
│       └── application.yml   # Application config
└── pom.xml                   # Maven dependencies
```

## 🧪 Testing Scenarios

### Scenario 1: Normal Processing
- Orders are processed successfully
- Running average updates in real-time

### Scenario 2: Temporary Failures
- Some orders fail (20% chance)
- Automatically sent to retry topic
- Successfully processed after retry

### Scenario 3: Permanent Failures
- Orders fail after 3 retries
- Sent to DLQ
- Logged for manual review

## 🔧 Troubleshooting

### Issue: Schema Registry Connection Failed
```bash
docker-compose restart schema-registry
```

### Issue: Topics Not Created
```bash
docker exec -it kafka kafka-topics --create \
  --bootstrap-server localhost:9092 \
  --topic orders-topic \
  --partitions 3 \
  --replication-factor 1
```

### Issue: Port Already in Use
```bash
docker-compose down
lsof -ti:9092 | xargs kill -9
docker-compose up -d
```

## 📝 Assignment Checklist

- [x] Kafka-based system with producer and consumer
- [x] Avro serialization with Schema Registry
- [x] Real-time price aggregation (running average)
- [x] Retry logic for temporary failures
- [x] Dead Letter Queue for permanent failures
- [x] Live demonstration capability
- [x] Git repository maintained

## 🎓 Learning Outcomes

1. Kafka producer/consumer implementation
2. Avro schema design and serialization
3. Error handling and retry patterns
4. Real-time stream processing
5. Docker containerization
6. Spring Boot Kafka integration

## 👨‍💻 Author

Created for Software Architecture Assignment - Chapter 3

## 📄 License

This project is created for educational purposes.