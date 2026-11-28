# AGENTS Guidelines for the current repository

## General
Before starting any task, read `../.github/.agents/AGENTS.md` if it exists and follow its instructions.
If and only if `../.github/.agents/AGENTS.md` does not exist, read `../.agents/AGENTS.md` if it exists and follow its instructions.

## Project
- .NET 10 Worker Service (Projects/KafkaToRestApiForwarder) that forwards Kafka events to the AudioDeviceRepoServer REST API.
- Follow existing C# style, dependency injection, options binding from appsettings sections, and nullable annotations.
- Keep the Kafka message contract (Contracts/MessagePayloadFields.cs) compatible with the producers: WinSoundScanner and LinuxSoundScanner.
- Keep forwarded requests compatible with the AudioDeviceRepoServer REST API; do not change its contract from here.
- Preserve delivery semantics unless the task changes them: commit the Kafka offset only after a message is forwarded, published to the dead-letter topic, or superseded by debouncing; keep retry and debouncing behavior.
- When adding or renaming settings, update appsettings.json, appsettings.Docker.json, deploy-via-docker/docker-compose.yml (`Kafka__*` environment variables) and README.md.
- Keep credentials and secrets out of committed files and logs.
- When behavior changes, add or update unit tests and README.md.

## Verification
- Build prerequisites: `git submodule update --init --recursive` (msbuildLib).
- Build: dotnet build KafkaToRestApiForwarder.sln
- Unit tests: dotnet test Tests/KafkaToRestApiForwarder.Tests/KafkaToRestApiForwarder.Tests.csproj
- Docker image (when relevant): docker build -f Projects/KafkaToRestApiForwarder/Dockerfile .
- Report checks actually run and any failures.
