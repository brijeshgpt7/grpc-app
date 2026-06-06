# CLAUDE.md

This file provides guidance to Claude Code (claude.ai/code) when working with code in this repository.

## Project Overview

A gRPC learning project with two independent Gradle subprojects demonstrating all four gRPC communication patterns in Java:

- `product-info-service/` — gRPC server hosting two services on port 50051
- `product-info-client/` — gRPC client exercising both services

Each subproject is self-contained with its own `build.gradle`, `settings.gradle`, and `gradlew`. There is no root-level Gradle build.

## Commands

Run from within the relevant subproject directory:

```bash
# Build (also generates proto stubs)
./gradlew build

# Generate proto stubs only
./gradlew generateProto

# Run server (blocks until killed)
./gradlew run        # in product-info-service/

# Run client (connects to localhost:50051, runs all tests, exits)
./gradlew run        # in product-info-client/

# Build fat JAR
./gradlew jar
```

There are no tests in this project.

## Architecture

### Proto → Java Code Generation

Both subprojects duplicate the `.proto` files under `src/main/proto/` and use the `com.google.protobuf` Gradle plugin to generate stubs into `build/generated/source/proto/main/{grpc,java}/`. These generated directories are added to `sourceSets.main.java.srcDirs` — do not check them in.

Two proto contracts:
- `product_info.proto` — `ProductInfo` service: unary `addProduct` / `getProduct`
- `order_management.proto` — `OrderManagement` service: all four patterns

### Server (`product-info-service`)

`GrpcServer` (main class) builds a single `Server` on port 50051 with two service implementations:

| Class | Service | Patterns |
|---|---|---|
| `ProductInfoImpl` | `ProductInfo` | Unary only |
| `OrderMgtServiceImpl` | `OrderManagement` | Unary, server-streaming, client-streaming, bidirectional |

`OrderMgtServiceImpl` initializes with 5 hardcoded orders (IDs 102–106) in a `HashMap`. `processOrders` (bidirectional) batches by `BATCH_SIZE=3` orders before flushing `CombinedShipment` responses, grouping by destination.

### Client (`product-info-client`)

Two client entry points share the same channel to `localhost:50051`:

- `GrpcClient` (main class) — runs both `ProductInfo` and `OrderManagement` tests in sequence
- `OrderMgtClient` — standalone client for `OrderManagement` only (more verbose/educational)

Pattern → stub type mapping enforced in both clients:
- Unary + server-streaming → `BlockingStub` (iterator for streaming)
- Client-streaming + bidirectional → async `Stub` with `StreamObserver` + `CountDownLatch`

### Key Constraints

- No TLS — `usePlaintext()` hardcoded for local development
- No persistence — all state is in-memory `HashMap`; server restart resets products, restores 5 seed orders
- Port 50051 is hardcoded in both server and client
