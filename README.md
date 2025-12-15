# Website Event Dashboard with Kafka

A simple Spring Boot application that tracks website page visits using Apache Kafka.

## Features

- **Auto Event Generation**: Automatically generates random page visit events every second
- **Real-time Consumer**: Displays page events in console in real-time
- **Analytics**: Counts page visits per page using Kafka Streams (10-second windows)
- **REST API**: Manually trigger custom events

## Architecture

```
Producer (Supplier) → Kafka Topic "page-events" → Consumer (displays events)
                                                 ↓
                                           Analytics (Kafka Streams)
                                                 ↓
                                         Topic "page-analytics"
```

## Prerequisites

- Java 17+
- Apache Kafka running on `localhost:9092`
- Maven

## Quick Start

### 1. Start Kafka

```bash
# Start Zookeeper
bin/zookeeper-server-start.sh config/zookeeper.properties

# Start Kafka
bin/kafka-server-start.sh config/server.properties
```

### 2. Run the Application

```bash
mvn spring-boot:run
```

The application will start on `http://localhost:8089`

## Usage

### View Auto-Generated Events

Events are automatically generated every second and displayed in the console:

```
===============================
📊 Page Visit Event Received:
   Page: /products
   User: user3
   Duration: 5432ms
   Time: Thu Dec 11 2025 10:30:15
===============================
```

### Send Custom Events via API

```bash
curl -X POST http://localhost:8089/api/events \
  -H "Content-Type: application/json" \
  -d '{
    "name": "/checkout",
    "user": "user123",
    "duration": 3000
  }'
```

### Check Analytics

Analytics are printed in the console every 10 seconds:

```
📈 Analytics: Page [/home] visited 8 times in last 10 seconds
📈 Analytics: Page [/products] visited 12 times in last 10 seconds
```

## API Endpoints

| Endpoint      | Method | Description              |
| ------------- | ------ | ------------------------ |
| `/api/events` | POST   | Send a custom page event |
| `/api/health` | GET    | Check service health     |
| `/api/info`   | GET    | Get service information  |

## Configuration

See `application.properties` for Kafka and Spring Cloud Stream configuration.

## Kafka Topics

- `page-events`: All page visit events
- `page-analytics`: Analytics results (page visit counts)

## Technology Stack

- Spring Boot 3.4.12
- Spring Cloud Stream
- Apache Kafka
- Kafka Streams
- Lombok
