# Website Event Dashboard - Complete Documentation

## 📚 Table of Contents

1. [Architecture Overview](#architecture-overview)
2. [Components Breakdown](#components-breakdown)
3. [Data Flow](#data-flow)
4. [File-by-File Explanation](#file-by-file-explanation)
5. [Configuration Details](#configuration-details)
6. [How It All Works Together](#how-it-all-works-together)

---

## 🏗️ Architecture Overview

This application tracks website page visits using **Apache Kafka** as a message broker and **Spring Cloud Stream** as the abstraction layer. It demonstrates the core concepts of event-driven architecture:

```
┌─────────────────────────────────────────────────────────────────┐
│                    Spring Boot Application                       │
│                                                                   │
│  ┌──────────────┐      ┌──────────────┐      ┌──────────────┐  │
│  │   Producer   │ ───> │ Kafka Topics │ ───> │   Consumer   │  │
│  │  (Supplier)  │      │              │      │  (Consumer)  │  │
│  └──────────────┘      └──────────────┘      └──────────────┘  │
│                              │                                    │
│                              ↓                                    │
│                        ┌──────────────┐                          │
│                        │  Analytics   │                          │
│                        │  (Function)  │                          │
│                        └──────────────┘                          │
│                              │                                    │
│  ┌──────────────┐           ↓                                    │
│  │  REST API    │      ┌──────────────┐                          │
│  │ (Controller) │      │   Results    │                          │
│  └──────────────┘      └──────────────┘                          │
└─────────────────────────────────────────────────────────────────┘
```

### Key Concepts:

- **Producer**: Generates events (page visits)
- **Consumer**: Processes events (displays them)
- **Processor**: Transforms events (analyzes them)
- **Topics**: Named channels where events flow
- **Kafka Streams**: Real-time stream processing engine

---

## 🧩 Components Breakdown

### 1. **Producer** (`Supplier<PageEvent>`)

- **What**: Generates fake page visit events
- **When**: Every 1 second (configured in `application.properties`)
- **Output**: Sends `PageEvent` objects to Kafka topic `page-events`

### 2. **Consumer** (`Consumer<PageEvent>`)

- **What**: Receives and displays page visit events
- **When**: Immediately when events arrive on topic
- **Input**: Reads `PageEvent` objects from Kafka topic `page-events`

### 3. **Analytics Processor** (`Function<KStream, KStream>`)

- **What**: Counts how many times each page is visited
- **When**: Continuously processes events using Kafka Streams
- **Input**: `page-events` topic
- **Output**: `page-analytics` topic (counts per page)

### 4. **REST API Controller**

- **What**: HTTP endpoints to interact with the system
- **Purpose**: Manually trigger events, check health, get info

---

## 📄 File-by-File Explanation

### 1. `SpringKafkaApplication.java` (Main Application)

**Location**: `src/main/java/me/medev/springkafka/`

```java
@SpringBootApplication
public class SpringKafkaApplication {
    public static void main(String[] args) {
        SpringApplication.run(SpringKafkaApplication.class, args);
    }

    @Bean
    public Supplier<PageEvent> pageEventSupplier() { ... }

    @Bean
    public Consumer<PageEvent> pageEventConsumer() { ... }
}
```

**Purpose**: Entry point of the application. Contains 2 key Spring Beans:

#### Bean 1: `pageEventSupplier()` - **Producer**

- **Type**: `Supplier<PageEvent>` (functional interface)
- **What it does**:

  - Creates random page visit events every second
  - Randomly picks from 5 pages: `/home`, `/products`, `/about`, `/contact`, `/blog`
  - Randomly picks from 5 users: `user1` to `user5`
  - Sets random duration: 1000-10000 milliseconds
  - Automatically sends to Kafka topic `page-events`

- **How Spring Cloud Stream knows it's a Producer**:
  - Method returns `Supplier<T>`
  - Configured in `application.properties` with `-out-0` suffix
  - Spring polls this supplier every 1 second (configurable)

#### Bean 2: `pageEventConsumer()` - **Consumer**

- **Type**: `Consumer<PageEvent>` (functional interface)
- **What it does**:

  - Listens to Kafka topic `page-events`
  - Receives each `PageEvent` object
  - Prints event details to console (page name, user, duration, time)

- **How Spring Cloud Stream knows it's a Consumer**:
  - Method returns `Consumer<T>`
  - Configured in `application.properties` with `-in-0` suffix
  - Spring automatically calls this when messages arrive

---

### 2. `PageEvent.java` (Entity/Model)

**Location**: `src/main/java/me/medev/springkafka/entities/`

```java
@Data
@NoArgsConstructor
@AllArgsConstructor
@Builder
public class PageEvent {
    private String name;      // Page URL (e.g., "/home")
    private String user;      // User ID
    private Date date;        // Timestamp of visit
    private long duration;    // How long user stayed (milliseconds)
}
```

**Purpose**: Data model representing a single page visit event.

**Annotations explained**:

- `@Data`: Lombok - auto-generates getters, setters, toString(), equals(), hashCode()
- `@NoArgsConstructor`: Lombok - generates empty constructor
- `@AllArgsConstructor`: Lombok - generates constructor with all fields
- `@Builder`: Lombok - enables builder pattern: `PageEvent.builder().name("...").build()`

**Why this structure?**:

- Simple POJO (Plain Old Java Object)
- Easily serialized to JSON for Kafka
- Contains all relevant info about a page visit

---

### 3. `KafkaAnalyticsConfig.java` (Analytics Processor)

**Location**: `src/main/java/me/medev/springkafka/config/`

```java
@Configuration
public class KafkaAnalyticsConfig {
    @Bean
    public Function<KStream<String, PageEvent>, KStream<String, Long>> pageEventAnalytics() {
        return (input) -> input
            .map((key, value) -> new KeyValue<>(value.getName(), value))
            .groupByKey(...)
            .windowedBy(TimeWindows.ofSizeWithNoGrace(Duration.ofSeconds(10)))
            .count(...)
            .toStream()
            .map(...);
    }
}
```

**Purpose**: Real-time stream processing using **Kafka Streams**.

**What it does - Step by Step**:

1. **Input**: Receives stream of `PageEvent` objects from `page-events` topic
2. **Map**: Extracts page name as the key: `(key=null, event) → (key="/home", event)`
3. **GroupByKey**: Groups all events with the same page name together
4. **WindowedBy**: Creates 10-second time windows (counts reset every 10 seconds)
5. **Count**: Counts how many events in each group within the window
6. **ToStream**: Converts back to stream
7. **Map**: Prints analytics and returns result

**Output Example**:

```
📈 Analytics: Page [/home] visited 8 times in last 10 seconds
📈 Analytics: Page [/products] visited 12 times in last 10 seconds
```

**Key Concepts**:

- `KStream`: Represents an unbounded stream of records
- `TimeWindows`: Tumbling window (non-overlapping, fixed size)
- `Materialized`: Stores state in a state store called "page-count-store"

---

### 4. `DashboardController.java` (REST API)

**Location**: `src/main/java/me/medev/springkafka/controller/`

```java
@RestController
@RequestMapping("/api")
public class DashboardController {
    @Autowired
    private StreamBridge streamBridge;

    @PostMapping("/events")
    public Map<String, Object> sendEvent(@RequestBody PageEvent event) { ... }

    @GetMapping("/health")
    public Map<String, String> health() { ... }

    @GetMapping("/info")
    public Map<String, Object> info() { ... }
}
```

**Purpose**: HTTP endpoints for external interaction.

#### Endpoint 1: `POST /api/events`

- **What**: Manually send a page event to Kafka
- **Input**: JSON body with page event
  ```json
  {
    "name": "/checkout",
    "user": "user123",
    "duration": 5000
  }
  ```
- **How**: Uses `StreamBridge` to dynamically send messages to Kafka topic
- **Response**: Confirmation with event details

#### Endpoint 2: `GET /api/health`

- **What**: Health check endpoint
- **Returns**: Simple status message

#### Endpoint 3: `GET /api/info`

- **What**: Application information
- **Returns**: Description, features, available endpoints

**Key Component**:

- `StreamBridge`: Spring Cloud Stream utility to send messages to any topic programmatically (not limited to pre-defined functions)

---

### 5. `JsonSerializer.java` & `JsonDeserializer.java`

**Location**: `src/main/java/me/medev/springkafka/config/`

**Purpose**: Convert Java objects to/from JSON for Kafka.

#### `JsonSerializer<T>`

```java
public class JsonSerializer<T> implements Serializer<T> {
    public byte[] serialize(String topic, T data) {
        return objectMapper.writeValueAsBytes(data);
    }
}
```

- **What**: Converts Java object → JSON bytes
- **When**: Before sending object to Kafka
- **Example**: `PageEvent` object → `{"name":"/home","user":"user1",...}`

#### `JsonDeserializer<T>`

```java
public class JsonDeserializer<T> implements Deserializer<T> {
    public T deserialize(String topic, byte[] data) {
        return objectMapper.readValue(data, targetType);
    }
}
```

- **What**: Converts JSON bytes → Java object
- **When**: After receiving from Kafka
- **Example**: `{"name":"/home",...}` → `PageEvent` object

**Why needed?**:

- Kafka stores messages as raw bytes
- We need to convert between Java objects and bytes
- Uses Jackson `ObjectMapper` for JSON conversion

---

### 6. `application.properties` (Configuration)

**Location**: `src/main/resources/`

```properties
# Basic Settings
spring.application.name=spring-kafka
server.port=8089
spring.kafka.bootstrap-servers=localhost:9092

# Function Definitions
spring.cloud.function.definition=pageEventSupplier;pageEventConsumer;pageEventAnalytics

# Producer Configuration
spring.cloud.stream.bindings.pageEventSupplier-out-0.destination=page-events
spring.cloud.stream.poller.fixed-delay=1000

# Consumer Configuration
spring.cloud.stream.bindings.pageEventConsumer-in-0.destination=page-events
spring.cloud.stream.bindings.pageEventConsumer-in-0.group=page-consumer-group

# Analytics Configuration
spring.cloud.stream.bindings.pageEventAnalytics-in-0.destination=page-events
spring.cloud.stream.bindings.pageEventAnalytics-out-0.destination=page-analytics
```

**Configuration Explained**:

#### 1. **Function Definition**

```properties
spring.cloud.function.definition=pageEventSupplier;pageEventConsumer;pageEventAnalytics
```

- Lists all Spring Cloud Function beans (separated by `;`)
- Spring scans for these bean names and activates them

#### 2. **Binding Naming Convention**

```
<functionName>-<in|out>-<index>
```

- `pageEventSupplier-out-0`: Producer output (index 0)
- `pageEventConsumer-in-0`: Consumer input (index 0)
- `pageEventAnalytics-in-0`: Processor input
- `pageEventAnalytics-out-0`: Processor output

#### 3. **Topic Mapping**

```properties
.destination=page-events
```

- Maps the binding to actual Kafka topic name
- `destination` = topic name in Kafka

#### 4. **Consumer Groups**

```properties
.group=page-consumer-group
```

- Groups consumers for load balancing
- Multiple instances with same group = only one receives each message
- Different groups = all receive each message

#### 5. **Producer Polling**

```properties
spring.cloud.stream.poller.fixed-delay=1000
```

- How often (milliseconds) to poll `Supplier` beans
- 1000ms = 1 second = generates 1 event per second

#### 6. **Content Type**

```properties
.content-type=application/json
```

- Tells Spring to serialize/deserialize as JSON
- Automatically uses Jackson for conversion

---

### 7. `pom.xml` (Dependencies)

**Location**: Root directory

**Key Dependencies**:

```xml
<!-- Spring Boot Web -->
<dependency>
    <groupId>org.springframework.boot</groupId>
    <artifactId>spring-boot-starter-web</artifactId>
</dependency>
```

- **Purpose**: REST API support (Controllers, HTTP)

```xml
<!-- Kafka Streams -->
<dependency>
    <groupId>org.apache.kafka</groupId>
    <artifactId>kafka-streams</artifactId>
</dependency>
```

- **Purpose**: Low-level Kafka Streams API for real-time processing

```xml
<!-- Spring Cloud Stream -->
<dependency>
    <groupId>org.springframework.cloud</groupId>
    <artifactId>spring-cloud-stream</artifactId>
</dependency>
```

- **Purpose**: High-level abstraction over messaging systems

```xml
<!-- Kafka Binder -->
<dependency>
    <groupId>org.springframework.cloud</groupId>
    <artifactId>spring-cloud-stream-binder-kafka</artifactId>
</dependency>
```

- **Purpose**: Connects Spring Cloud Stream to Kafka

```xml
<!-- Kafka Streams Binder -->
<dependency>
    <groupId>org.springframework.cloud</groupId>
    <artifactId>spring-cloud-stream-binder-kafka-streams</artifactId>
</dependency>
```

- **Purpose**: Enables Kafka Streams support in Spring Cloud Stream

```xml
<!-- Lombok -->
<dependency>
    <groupId>org.projectlombok</groupId>
    <artifactId>lombok</artifactId>
</dependency>
```

- **Purpose**: Reduces boilerplate code (@Data, @Builder, etc.)

---

## 🔄 Data Flow

### Complete Flow Diagram:

```
1. PRODUCER (Every 1 second)
   └─> pageEventSupplier() generates PageEvent
       └─> Serialized to JSON
           └─> Sent to Kafka Topic: "page-events"

2. KAFKA BROKER
   └─> Stores message in topic "page-events"
       └─> Broadcasts to all subscribers

3. CONSUMER #1 (pageEventConsumer)
   └─> Reads from "page-events"
       └─> Deserializes JSON to PageEvent
           └─> Prints to console

4. CONSUMER #2 (pageEventAnalytics - Kafka Streams)
   └─> Reads from "page-events"
       └─> Groups by page name
           └─> Counts in 10-second windows
               └─> Outputs to "page-analytics" topic
                   └─> Prints analytics to console

5. REST API (Optional)
   └─> POST /api/events
       └─> StreamBridge sends to "page-events"
           └─> Follows same flow as Producer
```

---

## 🎯 How It All Works Together

### Scenario: Application Starts

1. **Spring Boot Initialization**

   - Loads `SpringKafkaApplication.java`
   - Scans for `@Configuration` classes
   - Finds 3 function beans: `pageEventSupplier`, `pageEventConsumer`, `pageEventAnalytics`

2. **Spring Cloud Stream Setup**

   - Reads `application.properties`
   - Maps functions to Kafka topics:
     - Supplier → Producer → `page-events` topic
     - Consumer → Consumer → `page-events` topic
     - Function → Processor → `page-events` (in) & `page-analytics` (out)
   - Connects to Kafka broker at `localhost:9092`

3. **Kafka Topics Created** (if not exist)

   - `page-events`: Main event stream
   - `page-analytics`: Analytics results

4. **Producer Starts**

   - Every 1 second: `pageEventSupplier()` is called
   - Returns new `PageEvent` object
   - Spring serializes to JSON
   - Sends to `page-events` topic

5. **Consumers Start**

   - `pageEventConsumer()`: Listens and prints events
   - `pageEventAnalytics()`: Processes stream, counts visits

6. **REST API Ready**
   - Controller endpoints available at `http://localhost:8089/api/*`

---

### Example Execution Flow:

**Time: 0s**

```
Producer: Creates PageEvent(name="/home", user="user1", duration=3500)
→ Kafka Topic "page-events"
```

**Time: 0.1s**

```
Consumer #1: Receives event
→ Console Output:
  📊 Page Visit Event Received:
     Page: /home
     User: user1
     Duration: 3500ms
```

**Time: 0.2s**

```
Consumer #2 (Analytics): Receives event
→ Updates count for "/home" in 10-second window
→ (Waits for window to close before outputting)
```

**Time: 10s** (Window closes)

```
Analytics Output:
→ Console:
  📈 Analytics: Page [/home] visited 8 times in last 10 seconds
  📈 Analytics: Page [/products] visited 5 times in last 10 seconds
→ Kafka Topic "page-analytics"
```

---

## 🧠 Key Concepts Explained

### 1. **Spring Cloud Stream Functional Model**

Instead of annotations like `@EnableBinding`, `@StreamListener`, we use standard Java functional interfaces:

- **Supplier<T>**: Source (Producer) - Generates data
- **Consumer<T>**: Sink (Consumer) - Processes data
- **Function<T, R>**: Processor - Transforms data

Spring Cloud Stream automatically:

- Detects these beans
- Connects them to Kafka
- Handles serialization/deserialization
- Manages connections and retries

### 2. **Kafka Topics**

Think of topics as **named channels** or **event logs**:

- Producers write to topics
- Consumers read from topics
- Topics are persistent (stored on disk)
- Multiple consumers can read the same topic

### 3. **Consumer Groups**

- Consumers in the **same group**: Load balancing (one gets the message)
- Consumers in **different groups**: All receive the message

Example:

```
page-events topic
    ├─> Consumer Group "page-consumer-group" (pageEventConsumer)
    └─> Consumer Group "analytics-group" (pageEventAnalytics)
```

Both groups receive all messages independently.

### 4. **Kafka Streams**

- **Stateful processing**: Maintains state (counts, aggregations)
- **Windowing**: Process data in time-based chunks
- **Real-time**: Processes events as they arrive
- **Scalable**: Can be distributed across multiple instances

### 5. **StreamBridge**

Dynamic message sending:

- Not tied to predefined functions
- Send to any topic at runtime
- Useful for REST APIs, scheduled jobs, etc.

---

## 📋 Summary

| Component                     | Type      | Purpose            | Input               | Output                           |
| ----------------------------- | --------- | ------------------ | ------------------- | -------------------------------- |
| `pageEventSupplier`           | Producer  | Generate events    | None (timer)        | `page-events` topic              |
| `pageEventConsumer`           | Consumer  | Display events     | `page-events` topic | Console output                   |
| `pageEventAnalytics`          | Processor | Count visits       | `page-events` topic | `page-analytics` topic + Console |
| `DashboardController`         | REST API  | Manual interaction | HTTP requests       | HTTP responses                   |
| `PageEvent`                   | Model     | Data structure     | N/A                 | N/A                              |
| `JsonSerializer/Deserializer` | Utils     | JSON conversion    | Java ↔ Kafka        | Bytes ↔ Objects                  |

---

## 🚀 Running the Application

1. **Start Kafka**:

   ```bash
   # Terminal 1: Zookeeper
   bin/zookeeper-server-start.sh config/zookeeper.properties

   # Terminal 2: Kafka
   bin/kafka-server-start.sh config/server.properties
   ```

2. **Run Application**:

   ```bash
   mvn spring-boot:run
   ```

3. **Watch Console**:

   - Events appear every second
   - Analytics every 10 seconds

4. **Test API**:

   ```bash
   # Send custom event
   curl -X POST http://localhost:8089/api/events \
     -H "Content-Type: application/json" \
     -d '{"name":"/checkout","user":"user999","duration":8000}'

   # Check health
   curl http://localhost:8089/api/health

   # Get info
   curl http://localhost:8089/api/info
   ```

---

## 🎓 Learning Points

1. **Event-Driven Architecture**: Components communicate via events, not direct calls
2. **Decoupling**: Producer doesn't know about consumers (and vice versa)
3. **Scalability**: Can add more consumers/producers independently
4. **Real-time Processing**: Events processed as they arrive
5. **Functional Programming**: Clean, declarative style with Java functions
6. **Spring Cloud Stream**: Abstracts messaging complexity
7. **Kafka Streams**: Powerful stream processing without external tools

---

This documentation covers every file, component, and concept in the application. Feel free to ask if you need clarification on any specific part! 🎉
