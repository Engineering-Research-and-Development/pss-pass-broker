![Logo](docs/img/PSS-Pass.png)

# PSS-PASS-Broker

## Table of Contents
0. [Quick Start](#quick-start)
1. [Introduction](#1-introduction)
2. [System Architecture](#2-system-architecture)
3. [Core Components](#3-core-components)
4. [Configuration Reference](#4-configuration-reference)
5. [Deployment Guide](#5-deployment-guide)
6. [Apache Pulsar & Data Processing](#6-apache-pulsar--data-processing)
7. [Running the Broker](#7-running-the-broker)
8. [Error Handling & Reliability](#8-error-handling--reliability)
9. [Development](#9-development)

---

## Quick Start

How a value travels: **device → MQTT / OPC UA → Broker → Pulsar topic → Pulsar Function → Digital Environment**.

### Step 1: Start the infrastructure
```bash
cd Pulsar-Standard
docker compose up -d
```
Pulsar needs about a minute to start. When Dekaf (http://localhost:8090) shows the cluster, it is ready.

The Digital Environment (e.g. BaSyx) is not part of this stack. It only has to be reachable from the `broker` container, because the function runs there. A remote one needs nothing extra: use its URL in Step 5. Only if it runs as a local container, attach that container to the network so the function can reach it by name (e.g. `http://aas-env:8081`):
```bash
docker network connect pulsar-net <container-name>
```

### Step 2: Choose what the bridge listens to
Edit `src/config.yaml`:
- **MQTT**: `broker_host` and `topic_subscribe` (e.g. `plant1/#`).
- **OPC UA**: `server_url` and `nodes_to_subscribe`.
- **HTTP**: `port`. Devices then `POST` to `http://<bridge-host>:<port>/<topic>`, e.g. `/plant1/washer/42`. The URL path is the topic.
- Set `enabled: true` for the sources you use, and keep a matching entry under `pipelines`.

### Step 3: Work out the Pulsar topic name
Every source topic becomes its own Pulsar topic. The name is `persistent://public/default/` plus the source topic, with every character that is not a letter, digit, `_` or `-` replaced by `-`:

| Source topic | Pulsar topic |
| :--- | :--- |
| MQTT `plant1/washer/42` | `persistent://public/default/plant1-washer-42` |
| MQTT `test/data/test-data` | `persistent://public/default/test-data-test-data` |
| OPC UA node `ns=3;i=1001` | `persistent://public/default/ns-3-i-1001` |

The message content is forwarded unchanged. The bridge logs the Pulsar topic once, when it creates the producer for it.

### Step 4: Send data in the format the BaSyx updater understands
```json
{
  "submodelId": "https://demo.com/ids/thing/sm/technical-data/1",
  "elementsToUpdate": [
    { "idShortPath": "List.Property", "value": "7.5" }
  ]
}
```
- `submodelId`: the submodel id exactly as written in the AAS. The function encodes it for the BaSyx URL.
- `idShortPath`: the property inside the submodel. Nested elements are joined with `.`.
- `value`: the new value. One message can update several properties of the same submodel.

Data in a different shape needs its own function.

### Step 5: Point the function at your topic and BaSyx, then deploy it
In `Pulsar-Standard/pulsar-resources/function-config.yaml`:
```yaml
inputs: ["plant1-washer-42"]        # Pulsar topic name(s) from Step 3, short form
userConfig:
  basyxUrl: "http://aas-env:8081"   # Digital Environment to update: local container name or remote URL
```
Deploy it (Windows, requires Go). Run the same command again after any change:
```bat
cd Pulsar-Standard
deploy_pulsar_function.bat pulsar-resources\basyxupdater.go pulsar-resources\function-config.yaml
```

### Step 6: Start the bridge
From the project root (PowerShell). Mounting `config.yaml` means config changes only need a restart, not a rebuild:
```powershell
docker build -t pss-pass-broker:0.1 .
docker run --rm --name pss-pass-broker --network pulsar-net -v ${PWD}/src/config.yaml:/app/src/config.yaml pss-pass-broker:0.1
```
Using the HTTP source? Publish its port by adding `-p 8000:8000` to `docker run`.

### Step 7: Send a test message
The easiest way is a desktop MQTT client such as [MQTT Explorer](https://mqtt-explorer.com/): connect to `localhost:1883` and publish the JSON from Step 4 on your topic. Or from Command Prompt (cmd):
```bat
docker exec mosquitto mosquitto_pub -t plant1/washer/42 -m "..."
```
With the HTTP source (PowerShell):
```powershell
Invoke-RestMethod -Method Post -Uri http://localhost:8000/plant1/washer/42 -ContentType "application/json" -Body '{...}'
```

### Step 8: Check each hop
| Hop | Where to look |
| :--- | :--- |
| Bridge forwarded the message | Bridge console: `Forwarding message ... on topic '...'` |
| Topic received it | Dekaf, http://localhost:8090 → `public/default` → your topic |
| Function is running | `docker exec broker bin/pulsar-admin functions status --tenant public --namespace default --name basyxtest` → `"running": true` |
| Function updated BaSyx | `docker exec broker tail -n 50 logs/functions/public/default/basyxtest/basyxtest-0.log` → `[INFO] Updated ...` |
| Twin changed | BaSyx UI, or GET the property's `$value` from the BaSyx API |

---

## 1. Introduction

This project implements a modular broker to integrate industrial communication protocols, specifically **MQTT** and **OPC UA**, into a unified **Apache Pulsar** event streaming backbone.

![System Overview](docs/img/overview.png)

The system facilitates the **Industrial Digital Twin** context by standardizing disparate operational technology (OT) data into a common format suitable for **Asset Administration Shell (AAS)** transposition. To manage these Digital Twins, the architecture utilizes **Eclipse BaSyx** as the core AAS middleware. BaSyx acts as the authoritative repository and management layer for AAS models, ensuring that standardized data from the industrial floor is correctly reflected in the virtual representation of the assets.

By decoupling data ingestion (Sources) from data distribution (Destinations) and utilizing a robust middleware layer, the system ensures high availability, scalability, and data integrity through features like Dead Letter Queues (DLQ) and automatic retries.

---

## 2. System Architecture

The broker operates on a **Pipeline** architecture. Each pipeline connects a specific **Source** (data producer) to a **Destination** (data consumer) via an internal standardization layer.

### 2.1 Data Flow Architecture

1.  **Ingestion**: Protocol-specific adapters (Sources) connect to external systems (MQTT Brokers, OPC UA Servers).
2.  **Standardization**: Raw data is immediately converted into an immutable `Message` object. This creates a unified internal representation, crucial for AAS mapping.
3.  **Routing**: Each message is handed to every destination of its pipelines. Every destination has its own bounded queue, so a slow one never stalls the others.
4.  **Egress**: The Destination adapter (Pulsar) publishes the standardized messages to specific topics.

### 2.2 AAS Transposition (Digital Twin)

To support the Asset Administration Shell (AAS) model, all incoming data is normalized into a `Message` structure:

```python
@dataclass(frozen=True)
class Message:
    source_id: str  # Originating system (e.g., "machine-1-mqtt")
    topic: str  # Specific data point (e.g., MQTT topic or OPC UA NodeID)
    payload: bytes  # The actual data value
    timestamp: datetime  # Precise UTC timestamp of the event
    metadata: dict  # Protocol-specific metadata (e.g., OPC UA Quality)
```

**Mapping to AAS:**
-   **`topic`** $\rightarrow$ Maps to the AAS **SubmodelElement** `idShort`.
-   **`payload`** $\rightarrow$ Maps to the **Value** of the property.
-   **`timestamp`** $\rightarrow$ Ensures historical traceability for the Digital Twin state.
-   **`metadata`** $\rightarrow$ Captures context like "Data Quality" (Good/Bad/Uncertain) from OPC UA.

---

## 3. Core Components

### 3.1 Sources

Sources connect to industrial devices and listen for changes.

#### MQTT Source
-   **Function**: Subscribes to a wildcard topic pattern (e.g., `test/data/#`).
-   **Behavior**:
    -   listens to all messages matching the pattern.
    -   Maps the MQTT Topic to the `Message.topic`.
    -   Captures the payload as bytes.
-   **Resilience**: Auto-reconnects on broker failure (initial connection included) and re-subscribes after every reconnect.
-   **Optional**: `qos` (subscription QoS, default `0`), `keepalive` (default `60`), `broker_port` (default `1883`).

#### OPC UA Source
-   **Function**: Subscribes to specific Node IDs (DataChangeNotification).
-   **Behavior**:
    -   Uses `asyncua` to monitor variables.
    -   Maps the **NodeID** (e.g., `ns=3;i=1001`) to `Message.topic`.
    -   Captures the value and **SourceTimestamp** (falls back to the server timestamp, then to the receive time).
    -   **Payload**: the value as JSON (`true`, `[1,2]`, `"text"`, `null`). Structures become objects, byte strings base64, dates ISO 8601. NaN and infinity are sent as strings (`"nan"`).
    -   **Quality Handling**: Extracts status codes (Good/Bad) into `metadata`; the Pulsar destination sends it as the `quality` message property.
    -   **Sampling**: with the default `queue_size: 0` the server keeps only the latest value per publishing interval. Set `queue_size` (e.g. `10`) to receive every intermediate change.
-   **Resilience**: asyncua's watchdog and the subscription status detect a lost server; the session is re-established every 5 s until it is back.

#### HTTP Source
-   **Function**: Runs a small HTTP server that accepts `POST` requests.
-   **Behavior**:
    -   Maps the **URL path** to `Message.topic` (`POST /plant1/washer/42` → `plant1/washer/42`).
    -   The path is URL-decoded and the query string ignored (`/plant%201/x?a=1` → `plant 1/x`).
    -   Captures the request body as bytes (max 5 MiB - 64 KiB, so it fits Pulsar's default 5 MiB message limit). Larger bodies get `413`.
    -   Answers `202 Accepted`; `400` for an empty path, an invalid `Content-Length` or a truncated body; `411` without `Content-Length` (chunked bodies are not supported).
    -   HTTP/1.1 keep-alive: clients can send many messages over one connection.
-   **Security**: No authentication. Only expose the port on a trusted network.

### 3.2 Destinations

#### Apache Pulsar Destination
-   **Function**: Publishes standardized messages to a Pulsar cluster.
-   **Features**:
    -   **Dynamic Producer Creation**: Producers are created on-the-fly based on the incoming topic/node.
    -   **Topic mapping**: `persistent://<tenant>/<namespace>/<topic>` (default `public/default`) with every character outside `[a-zA-Z0-9_-]` replaced by `-` (`plant1/washer` and `plant1-washer` share a topic).
    -   **Message properties**: `source_id` (the source's config name) and `source_topic` (the original, unmapped topic), so consumers can tell shared topics apart. OPC UA adds `quality`.
    -   **Asynchronous, batched sends**: messages are pipelined to Pulsar (batches flushed every 1 ms) instead of one blocking round trip each. Order per topic is preserved. The `event_timestamp` is the message timestamp.
    -   **Resilience**: the Pulsar client reconnects and re-sends on its own. With `send_timeout_seconds: 0` (default) it never gives up: during an outage the producer queue fills and the sources are blocked (backpressure) instead of messages being dropped.
    -   **Dead Letter Queue (DLQ)**: Messages that fail anyway (producer creation failure, oversized message, or a send timeout if you set one) are routed to the DLQ topic with metadata describing the failure reason.
    -   **Duplicates**: after a Pulsar outage, re-sent in-flight messages can arrive twice (at-least-once). Enable broker deduplication to drop them: `bin/pulsar-admin namespaces set-deduplication public/default --enable`.

#### HTTP Destination
-   **Function**: Sends each message body unchanged to one HTTP endpoint (`POST` by default).
-   **Features**:
    -   The source topic is sent in the `X-Topic` header.
    -   Custom `headers` (e.g. `Authorization`) are added to every request.
    -   One worker thread with a persistent (keep-alive) connection; message order is preserved. `https://` URLs are supported. Proxy environment variables are not used.
    -   **Resilience**: Network errors and `5xx` answers are retried with exponential backoff (2, 2, 4, 8 s; `retry_attempts`, default 5). `4xx` answers are not retried.
    -   **Backpressure**: up to `queue_size` (default 10000) messages are buffered; when full, the sources wait.
    -   **No DLQ**: A message that still fails after the retries is logged and dropped. Use Pulsar when messages must not be lost.

### 3.3 Runtime
-   One process. Each source runs in its own thread (paho's network thread, the HTTP server, an asyncio loop for OPC UA) and hands each message directly to its pipeline's destinations; a failing destination does not stop the others.
-   **Startup** fails fast (exit code 1) on an invalid config, an unknown source/destination `type`, an unreachable Pulsar or a busy HTTP port.
-   **Shutdown** on `SIGTERM`/`SIGINT` (e.g. `docker stop`): the sources stop first, then the destinations flush what is in flight, so accepted messages are delivered.

---

## 4. Configuration Reference

The system is configured via `config.yaml`. In there it is also possible to enable/disable each source if required.

### 4.1 Sources Configuration
**OPC UA:**
```yaml
sources:
  opcua:
    enabled: true
    server_url: "opc.tcp://<host>:4840/"
    nodes_to_subscribe:
      - "ns=3;i=1001"
      - "ns=3;i=1002"
```

**MQTT:**
```yaml
sources:
  mqtt:
    enabled: true
    broker_host: "mosquitto"
    broker_port: 1883
    topic_subscribe: "factory/machines/#"
    client_id: "broker-client-1"
```

Each key under `sources`/`destinations` is a name; the type defaults to the name. To configure two instances of the same type, give them different names and a `type`:
```yaml
sources:
  plant1:
    type: mqtt
    enabled: true
    broker_host: "mosquitto-plant1"
    topic_subscribe: "plant1/#"
```

**HTTP:**
```yaml
sources:
  http:
    enabled: true
    host: "0.0.0.0"
    port: 8000
```

### 4.2 Destinations Configuration
```yaml
destinations:
  pulsar:
    enabled: true
    service_url: "pulsar://broker:6650" # pulsar docker container
    tenant: "public" # topics go to persistent://<tenant>/<namespace>/; both must exist
    namespace: "default"
    publishing:
      send_timeout_seconds: 0 # 0 = retry until Pulsar is back; > 0 = give up after that and use the DLQ
      dlq_topic: "persistent://public/default/pulsar-broker-dlq"

  http:
    enabled: true
    url: "http://my-service:8080/ingest"
    method: "POST"
    headers:
      Content-Type: "application/json"
    retry_attempts: 5
    queue_size: 10000
```

### 4.3 Pipelines
Define how data moves. You can run multiple pipelines simultaneously.
```yaml
pipelines:
  - name: "mqtt_to_pulsar"
    source: "mqtt"
    destination: "pulsar"
    
  - name: "opcua_to_pulsar"
    source: "opcua"
    destination: "pulsar"
```

A pipeline whose source or destination is not enabled is skipped with a warning; with no valid pipeline the broker exits with code 1.

---

## 5. Deployment Guide

The deployment relies on a containerized environment orchestrated via **Docker Compose**. All infrastructure configurations are located in the `Pulsar-Standard/` directory.

### 5.1 Directory Structure
Ensure your `Pulsar-Standard` folder is set up as follows:

```text
Pulsar-Standard/
├── docker-compose.yaml      # Service orchestration
├── pulsar-config/
│   └── client.conf          # Pulsar client settings
├── connectors/              # Pulsar IO Connectors (NAR files)
│   └── pulsar-io-influxdb-4.1.2.nar
├── data/                    # Persistent storage (Zookeeper, Bookkeeper, InfluxDB)
└── mosquitto/               # MQTT Broker config
└── pulsar-resources/        # Pulsar Functions
```

### 5.2 Service Stack Architecture

The `docker-compose.yaml` orchestrates a comprehensive industrial data platform. Below is a breakdown of the key services and their specific roles within this architecture:

| Service | Role | Port (Host) | Description |
| :--- | :--- | :--- | :--- |
| **Broker** | Core Messaging | `6650` (Binary), `9553` (HTTP) | The central Pulsar broker handling producers, consumers, and functions. |
| **Zookeeper** | Metadata Store | *(Internal)* | Manages cluster coordination and configuration. |
| **Bookkeeper** | Storage Engine | *(Internal)* | Handles persistent storage of messages (ledgers). |
| **Mosquitto** | MQTT Broker | `1883` | The entry point for industrial IoT devices. |
| **InfluxDB** | Time-Series DB | `8086` | Stores historical metric data processed by the broker. |
| **Dekaf** | Management UI | `8090` | Web interface for managing Pulsar tenants and topics. |

**Networking**: All services communicate via an internal bridge network (`pulsar-net`). Host ports are exposed to allow local development tools and the Broker application to connect from the host machine.

### 5.3 Installing Connectors (InfluxDB)
To use Pulsar IO connectors (e.g., `pulsar-io-influxdb`), follow these steps:

1.  **Download the Connector**: Get the `.nar` file (in our case: `pulsar-io-influxdb-4.1.2.nar`) compatible with your Pulsar version from [here](https://pulsar.apache.org/download/#connectors).
2.  **Place in Directory**: Save it to `Pulsar-Standard/connectors/`.
3.  **Mount Volume**: Ensure your `broker` service in `docker-compose.yaml` includes the volume mount for `./connectors:/pulsar/connectors`.
4.  **Configure the Sink**: You must also provide a configuration file (e.g., `pulsar-config/influxdb-sink-config.yaml`) defining the connection details:
    ```yaml
    configs:
      influxdbUrl: "http://influxdb:8086"
      token: "your-token"
      organization: "pulsar"
      bucket: "pulsar-bucket"
    ```
    This file is used when creating the sink via `pulsar-admin` to map the topic data to the database.

### 5.4 Running the Infrastructure
1.  Navigate to the directory:
    ```bash
    cd Pulsar-Standard
    ```
2.  Start the stack:
    ```bash
    docker-compose up -d
    ```
3.  Verify the broker is healthy:
    ```bash
    docker logs -f broker
    ```

---

## 6. Apache Pulsar & Data Processing

### 6.1 Overview

Apache Pulsar acts as the central nervous system of this architecture. It is a cloud-native, distributed messaging and streaming platform that ensures decoupling between the high-frequency industrial data ingestion (MQTT/OPC UA) and the downstream Digital Twin systems (AAS). We utilize it for its high throughput, low latency, and built-in support for *"Functions"*, which are lightweight scripts that operate directly on topics and help transforming data or perform event-based actions.

### 6.2 Management UI: Dekaf

To visualize topics, monitor message throughput, and manage namespaces, we utilize **Dekaf UI**, a modern, lightweight web interface for Pulsar.

Dekaf provides a user-friendly dashboard to inspect tenants, namespaces, topics, and subscriptions without needing complex CLI commands.
*   **Documentation & Repo**: [https://github.com/visortelle/dekaf](https://github.com/visortelle/dekaf)

### 6.3 Pulsar Functions

Pulsar Functions allow us to run serverless-style logic directly on the message bus. In this project, we use a custom **Go function** (`basyxupdater.go`) to act as the bridge between the raw Pulsar messages and the AAS server (Eclipse BaSyx).

**Role of `basyxupdater`**:
1.  **Ingest**: Reads JSON messages from the `test-data` topic.
2.  **Process**: Parses updates for AAS Submodels (identifying `idShortPath` and values).
3.  **Patch**: Sends HTTP PATCH requests to the BaSyx API server to update the Digital Twin.
4.  **Log**: Writes historical data points to **InfluxDB** for time-series analysis.

*Note: The BaSyx URL is set in `function-config.yaml` (`userConfig.basyxUrl`) and the input topics in `inputs`. The InfluxDB settings are still hardcoded in the Go file.*

### 6.4 Creating & Deploying Functions

The following guide details how to compile and deploy the `basyxupdater` function into the Pulsar broker container.

#### Prerequisites
*   `function-config.yaml`: Defines the function name, input topics, and runtime.
*   `basyxupdater.go`: The source code.

#### Step 1: Cross-Compile for Linux/AMD64
Since the Pulsar broker runs in a Linux Docker container, we must cross-compile the Go binary from the host machine.

Open PowerShell in the project root:
```powershell
# 1. Set environment variables for cross-compilation
$Env:GOOS = "linux"
$Env:GOARCH = "amd64"

# 2. Initialize Go module (if not already done)
go mod init basyxupdater
go get github.com/apache/pulsar/pulsar-function-go/pf
go get github.com/influxdata/influxdb-client-go/v2

# 3. Compile the binary
go build -o basyxupdater basyxupdater.go
```

#### Step 2: Transfer Files to Container
Copy the compiled binary and configuration file into the running Pulsar broker container.
```powershell
# Check your container name (usually 'pulsar' or 'broker')
docker ps

# Copy files to a temporary path inside the container
docker cp basyxupdater broker:/pulsar/download/basyxupdater
docker cp function-config.yaml broker:/pulsar/download/function-config.yaml
```

#### Step 3: Register the Function
Execute the creation command inside the container.
```bash
# Enter the container
docker exec -it pulsar bash

# Create the function
pulsar-admin functions create \
  --go /pulsar/download/basyxupdater \
  --function-config-file /pulsar/download/function-config.yaml
```

#### Step 4: Verification
Verify that the function is running and registered correctly.

```bash
# Check configuration
pulsar-admin functions get --name basyxtest --tenant public --namespace default

# Check runtime status
pulsar-admin functions status --name basyxtest --tenant public --namespace default
```
*Result: You should see `"running": true` in the JSON output.*

---

## 7. Running the Broker

The broker is the application that bridges the sources (MQTT/OPC UA) to the Pulsar backbone. It should be started after the infrastructure (Section 5.4) is up and running.

### 7.1 Build the Docker Image
From the root directory of the project, build the container image:
```bash
docker build -t pss-pass-broker:0.1 .
```

### 7.2 Run the Broker
To run the broker and connect it to the Pulsar network:
```bash
docker run --rm \
  --name pss-pass-broker \
  --network pulsar-net \
  pss-pass-broker:0.1
```

### 7.3 Configuration Override (Optional)
If you want to use a different configuration file without rebuilding the image, you can mount it as a volume:
```bash
docker run --rm \
  --name pss-pass-broker \
  --network pulsar-net \
  -v ${PWD}/custom-config.yaml:/app/src/config.yaml \
  pss-pass-broker:0.1
```

---

## 8. Error Handling & Reliability

-   **Connection Loss**: MQTT and OPC UA sources reconnect indefinitely; Pulsar producers reconnect on their own.
-   **Pulsar outage**: sends wait (backpressure) until Pulsar is back; nothing is dropped by default.
-   **Data Safety**: Messages that cannot be published are written to the DLQ; administrators should monitor it to replay or investigate failed messages. Messages are only lost when the DLQ is unreachable too (logged as `CRITICAL`), when an HTTP destination exhausts its retries, or when the process is killed (not stopped) with messages in flight.

## 9. Development

```bash
uv sync                 # installs the dev group too (pytest, ruff)
uv run pytest           # unit + local integration tests, no Docker needed
uv run ruff check . && uv run ruff format --check .
uv run broker --config src/config.yaml
```

---

![Footer](docs/img/footer.png)