# kafka-to-rest-api-forwarder (KafkaToRestApiForwarder)

A forwarding microservice for sound messages in the Apache Kafka-based message workflow between scanners and a REST API.
KafkaToRestApiForwarder is similar to a RmqToRestApiForwarder microservice, leveraging the alternative RabbitMQ-based workflow.

## Motivation

KafkaToRestApiForwarder's purpose is to forward and deliver the Kafka events produced by Windows and Linux Sound Scanners (see [WinSoundScanner](https://github.com/collect-sound-devices/win-sound-scanner-go) and [LinuxSoundScanner](https://github.com/collect-sound-devices/linux-sound-scanner) )
to the audio device repository REST API, see [AudioDeviceRepoServer](https://github.com/collect-sound-devices/audio-device-repo-server).

## Place in *collect-sound-devices* Architecture

Apache Kafka is the request transport between the scanners and this forwarder.

```mermaid
flowchart BT

classDef dottedBox fill:transparent, fill-opacity:0.55, stroke-dasharray:10 8, stroke-width:2px;
classDef stressedBox fill:#f0f0f0,fill-opacity:0.2,stroke-width:4px;
classDef invisibleNode fill:transparent, stroke:transparent;

coreAudioApi["Core Audio
(Windows API) or
Pulse Lib
(Linux PulseAudio)"]

    class invisible1 invisibleNode
    winSoundScannerService["WinSoundScanner
    (Windows Service) or
    LinuxSoundScanner
    (Docker Container)"]
    invisible2["
    
    
    
    
    "]
    class invisible2 invisibleNode

subgraph eventTopicKafkaMicroservice["
    "]
    eventTopic[("Event Topic
    (Kafka topic)")]
    kafkaRestForwarder["KafkaToRestApiForwarder
    (.NET microservice)"]
end
class eventTopicKafkaMicroservice stressedBox
    
subgraph requestQueueRabbitMqMicroservice["
"]
    requestQueue[("Request Queue
    (RabbitMQ channel)")]
    class requestQueue dottedBox
    rabbitMqRestForwarder["RmqToRestApiForwarder
    (.NET microservice)"]
    class rabbitMqRestForwarder dottedBox
end
class requestQueueRabbitMqMicroservice dottedBox

deviceRepositoryApi["Device Repository Server
(REST API)"]

winSoundScannerService --> |Access device| coreAudioApi
coreAudioApi --->|Device events| winSoundScannerService

winSoundScannerService ---> |Publish device events| eventTopic
winSoundScannerService -..->|Publish request messages| requestQueue

eventTopic -->|Fetch events| kafkaRestForwarder
kafkaRestForwarder --> |Detect events| eventTopic
kafkaRestForwarder --->|POST/PUT requests| deviceRepositoryApi
requestQueue -->|Fetch messages| rabbitMqRestForwarder
rabbitMqRestForwarder --> |Detect messages| requestQueue
rabbitMqRestForwarder -..->|POST/PUT requests| deviceRepositoryApi
```

## Functions

- (Background) The Windows and Linux Sound Scanners transform the sound events into HTTP requests
 and publish them as events to a colocated Kafka topic.
- KafkaToRestApiForwarder runs in a Docker container on the same machine.
- It reads the events from a local Kafka topic and POSTs/PUTs to the configured API base URL.
- It applies debouncing of frequent volume-change PUT-requests.
  * The respective time window is configurable via `Kafka:Consumer:VolumeChangeEventDebouncingWindowInMilliseconds`.
- It guarantees reliable delivery with delayed retries
  * It retries failed API calls before committing the consumed Kafka offset.
  * It tries to awake the API if configured.  
  * A message is published to a dead-letter topic after the retry max is reached.
  * See settings: `Kafka:MessageDelivery:RetryDelayInSeconds`, `Kafka:MessageDelivery:MaxRetryAttempts`, `Kafka:Consumer:DeadLetterTopic`.


## Message Forwarding Pattern & Debouncing

KafkaToRestApiForwarder implements a message forwarding pattern that includes debouncing
for frequent volume change events and reliable delivery with retries and a dead-letter topic.

```mermaid
flowchart BT

classDef invisibleNode fill:transparent,stroke:transparent;
classDef dottedBox fill:transparent,fill-opacity:0.55, stroke-dasharray:20 5,stroke-width:2px;

subgraph scannerService["win-sound-scanner-go or linux-sound-scanner"]
    invisible1["
    
    
    
    
    "]
    class invisible1 invisibleNode
    A["WinSoundScanner
    (Windows Service) or
    LinuxSoundScanner
    (Docker Container)"]
    invisible2["
    
    
    
    
    "]
    class invisible2 invisibleNode
end
class scannerService dottedBox


subgraph forwarder["KafkaToRestApiForwarder"]
    invisible3["
    
    
    
    
    "]
    class invisible3 invisibleNode
    B["Event Queue
    (Kafka topic)"]
    C["KafkaConsumerService
    (BackgroundService)"]
    D["DebounceWorker
    (render/capture workers)"]
    F["TryForwardOrPublishToDeadLetterAsync
    (commit / retry / dead-letter)"]
    E["ForwardAsync"]
    G["ForwardWithRetriesAsync
    (delayed retry attempts)"]
    H["Dead-letter Topic
    (.failed)"]
    invisible4["
    
    
    
    
    "]
    class invisible4 invisibleNode
end
class forwarder dottedBox


deviceRepositoryApi["Device Repository Server
(REST API)"]

A -->|"Publish Kafka events"| B
B -->|"Consume"| C
C -->|"Enqueue volume events"| D
C -->|"Process other events directly"| F
D -->|"winner event"| F
F -->|"POST / PUT attempt"| E
E -->|"HTTP request"| deviceRepositoryApi
F -->|"on failure<br>attempts remaining"| G
G -->|"delay expires<br>next attempt"| F
F -->|"max retries exceeded"| H

```

## Technologies Used

- KafkaToRestApiForwarder:
  - **.NET 10 Worker Service / Generic Host** builds the forwarding service.
  - **Confluent.Kafka** library for interacting with Kafka.
  - **NLog** logging library for .NET.
  - Distributed as a Docker container, see `deploy-via-docker/docker-compose.yml`. The respective images are built via GitHub Actions CI/CD pipeline
    and published to Docker Hub (`danzigereduard/kafka-to-rest-api-forwarder`).
- Kafka:
  - Distributed as a Docker container, see the official Apache Kafka Docker image and `docker-compose.yml`.

## Installation

1. Install Docker Desktop on the target machine
2. Download `docker-compose.yml` from the latest release assets [Release](https://github.com/collect-sound-devices/kafka-to-rest-api-forwarder/releases/latest) into a rollout folder.
3. Create a `logs` subfolder there.
4. Use `docker compose` to bring the Kafka and kafka-to-rest-api-forwarder containers up on the host machine:<br>
   Open a PowerShell prompt in the rollout folder and run:
     ```powershell
     docker compose up -d
     ```

## Developer Environment: How to Build and Run (Windows)

1. Install Visual Studio 2026 or the .NET 10 SDK
2. Fetch the `msbuildLib` submodule, restore packages and build the solution:

    ```powershell
    git submodule update --init --recursive
    dotnet build KafkaToRestApiForwarder.sln -c Release
    ```

3. Run the unit tests (CI runs them on every pull request and before each release):

    ```powershell
    dotnet test Tests/KafkaToRestApiForwarder.Tests/KafkaToRestApiForwarder.Tests.csproj -c Release
    ```

## Changelog
- 2026-11-29: Unit tests run in CI on pull requests, on `develop` and before each release
- 2026-06-18: Logging runtime version, build information and operating system details at startup
- 2026-06-16: Debouncing of frequent volume-change PUT-requests 
- 2026-06-03: Extra API service is used to start an Audio Repository API Codespace 
- 2026-05-25: Initialized as alternative to RabbitMQ-to-REST-API-Forwarder

## License

This project is licensed under the terms of the [MIT License](LICENSE).

## Contact

Eduard Danziger

Email: [edanziger@gmx.de](mailto:edanziger@gmx.de)
