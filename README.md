# MMOServer

A runnable C++17 MMO server MVP with a TCP gateway, matchmaking, social, chat, mail, leaderboard, and Redis/MySQL/Kafka-backed persistence paths.

## Status

This repository is an MVP that is useful for local development, protocol debugging, and end-to-end integration testing.

- The transport frame is still a custom binary header defined in `common/protocol/message.h`.
- The message body has been switched to protobuf and is defined in `proto/payload.proto`.
- The protobuf schema currently wraps a generic `map<string, string>`, so commands are not yet modeled as strongly typed protobuf messages.
- Redis uses the in-repo RESP client.
- MySQL currently attempts a native client connection first and falls back to `docker exec mysql ...` when the local client stack is not usable.
- Kafka publishing currently uses Kafka CLI tools inside the Docker container, not `librdkafka`.

Because of the MySQL/Kafka fallback path, integration tests pass but can be slow.

## Layout

- `app/`: application assembly and route registration
- `gateway/`: epoll-based TCP gateway, sessions, routing
- `matching/`: matchmaking and room creation
- `social/`: friend flows
- `chat/`: chat and mail services
- `rank/`: leaderboard
- `common/`: protocol, storage adapters, logging, config, ids
- `proto/`: protobuf schema and generated C++/Python outputs
- `scripts/`: local bootstrap, service startup, smoke test helpers
- `tests/`: protocol and integration tests

## Dependencies

Local development assumes:

- Docker
- CMake 3.28+
- Ninja
- g++ with C++17 support
- Python 3
- `curl`

The repository includes helper scripts that unpack native dependencies under `/tmp` so you can build without system-wide protobuf dev packages.

## Build

```bash
./scripts/bootstrap_native_deps.sh
./scripts/bootstrap_protobuf_deps.sh
cmake -S . -B build -G Ninja
cmake --build build
```

If you already have compatible protobuf or MySQL client libraries installed, you can override:

```bash
MMOSERVER_NATIVE_DEPS_ROOT=/custom/root
MMOSERVER_PROTOBUF_DEPS_ROOT=/custom/root
```

## Start Local Services

```bash
./scripts/up_redis.sh
./scripts/up_mysql.sh
./scripts/up_kafka.sh
```

Defaults:

- Redis: `127.0.0.1:6379`
- MySQL: `127.0.0.1:3306`, user `mmo`, password `mmo`
- Kafka: `127.0.0.1:9092`

## Run The Server

```bash
./build/mmo_server --port 7777
```

Issue a login token:

```bash
./build/mmo_server --issue-token 10001
```

## Run Tests

```bash
ctest --test-dir build --output-on-failure
```

The full test suite expects Redis, MySQL, and Kafka to already be running.

## Smoke Test

Start the server in one terminal, then run:

```bash
./scripts/smoke_test.sh 127.0.0.1 7777
```

The smoke test validates:

- login and heartbeat
- friend apply / accept / list
- private chat push
- mail list
- leaderboard query
- matchmaking success push
- room chat push

## Protocol

The wire protocol is:

1. A fixed custom frame header with `magic/version/cmd/sequence/body_length/checksum`
2. A protobuf-encoded payload body using `mmo.proto.PayloadEnvelope`

Schema:

```proto
message PayloadEnvelope {
  map<string, string> fields = 1;
}
```

If you change `proto/payload.proto`, regenerate the checked-in outputs:

```bash
./scripts/bootstrap_protobuf_deps.sh
LD_LIBRARY_PATH=/tmp/mmo_protobuf_deps/root/usr/lib/x86_64-linux-gnu \
  /tmp/mmo_protobuf_deps/root/usr/bin/protoc \
  --cpp_out=. \
  --python_out=. \
  proto/payload.proto
```

## CI

GitHub Actions runs:

```bash
cmake -S . -B build -G Ninja
cmake --build build
ctest --test-dir build --output-on-failure
```

The workflow also boots Redis, MySQL, and Kafka using the provided scripts so the integration tests can run on a fresh runner.
