cmake_minimum_required(VERSION 3.28)

project(MMOServer LANGUAGES CXX)

set(CMAKE_CXX_STANDARD 17)
set(CMAKE_CXX_STANDARD_REQUIRED ON)
set(CMAKE_CXX_EXTENSIONS OFF)

option(MMOSERVER_BUILD_TESTS "Build MMOServer tests" ON)

find_package(Threads REQUIRED)

set(MMOSERVER_NATIVE_DEPS_ROOT "$ENV{MMOSERVER_NATIVE_DEPS_ROOT}" CACHE PATH "Path to unpacked native client dependencies")
if(NOT MMOSERVER_NATIVE_DEPS_ROOT)
    set(MMOSERVER_NATIVE_DEPS_ROOT "/tmp/mmo_native_deps/root" CACHE PATH "Path to unpacked native client dependencies" FORCE)
endif()

set(MMOSERVER_PROTOBUF_DEPS_ROOT "$ENV{MMOSERVER_PROTOBUF_DEPS_ROOT}" CACHE PATH "Path to unpacked protobuf dependencies")
if(NOT MMOSERVER_PROTOBUF_DEPS_ROOT)
    set(MMOSERVER_PROTOBUF_DEPS_ROOT "/tmp/mmo_protobuf_deps/root" CACHE PATH "Path to unpacked protobuf dependencies" FORCE)
endif()

find_library(MYSQLCLIENT_LIB
    NAMES mysqlclient mariadb
    PATHS
        ${MMOSERVER_NATIVE_DEPS_ROOT}/usr/lib/x86_64-linux-gnu
    NO_DEFAULT_PATH)
if(NOT MYSQLCLIENT_LIB)
    find_library(MYSQLCLIENT_LIB
        NAMES mysqlclient mariadb
        PATHS /lib/x86_64-linux-gnu /usr/lib/x86_64-linux-gnu)
endif()
if(NOT MYSQLCLIENT_LIB)
    message(FATAL_ERROR "MySQL client library not found. Run scripts/bootstrap_native_deps.sh or install libmysqlclient.")
endif()
get_filename_component(MYSQLCLIENT_LIB_DIR "${MYSQLCLIENT_LIB}" DIRECTORY)

find_path(PROTOBUF_INCLUDE_DIR
    NAMES google/protobuf/message_lite.h
    PATHS
        ${MMOSERVER_PROTOBUF_DEPS_ROOT}/usr/include
    NO_DEFAULT_PATH)
if(NOT PROTOBUF_INCLUDE_DIR)
    find_path(PROTOBUF_INCLUDE_DIR
        NAMES google/protobuf/message_lite.h
        PATHS /usr/include)
endif()
if(NOT PROTOBUF_INCLUDE_DIR)
    message(FATAL_ERROR "Protobuf headers not found. Run scripts/bootstrap_protobuf_deps.sh or set MMOSERVER_PROTOBUF_DEPS_ROOT.")
endif()

find_library(PROTOBUF_LIB
    NAMES protobuf-lite protobuf
    PATHS
        ${MMOSERVER_PROTOBUF_DEPS_ROOT}/usr/lib/x86_64-linux-gnu
    NO_DEFAULT_PATH)
if(NOT PROTOBUF_LIB)
    find_library(PROTOBUF_LIB
        NAMES protobuf-lite protobuf
        PATHS /lib/x86_64-linux-gnu /usr/lib/x86_64-linux-gnu)
endif()
if(NOT PROTOBUF_LIB)
    message(FATAL_ERROR "Protobuf library not found. Run scripts/bootstrap_protobuf_deps.sh or install libprotobuf-lite.")
endif()
get_filename_component(PROTOBUF_LIB_DIR "${PROTOBUF_LIB}" DIRECTORY)

add_library(mmo_core
    common/crc/crc32.cpp
    common/protocol/message.cpp
    common/protocol/payload.cpp
    proto/payload.pb.cc
    common/logger/async_logger.cpp
    common/config/config_manager.cpp
    common/kafka_client/kafka_client.cpp
    common/mysql_client/mysql_client.cpp
    common/redis_client/redis_client.cpp
    common/storage/event_bus.cpp
    common/storage/player_store.cpp
    common/util/snowflake.cpp
    gateway/token_auth.cpp
    gateway/session_manager.cpp
    gateway/router.cpp
    gateway/gateway_server.cpp
    matching/room_service.cpp
    matching/match_service.cpp
    social/social_service.cpp
    chat/chat_service.cpp
    chat/mail_service.cpp
    rank/leaderboard_service.cpp
    app/mmo_server_app.cpp
)

target_include_directories(mmo_core PUBLIC ${CMAKE_CURRENT_SOURCE_DIR} ${PROTOBUF_INCLUDE_DIR})
target_link_libraries(mmo_core PUBLIC Threads::Threads ${MYSQLCLIENT_LIB} ${PROTOBUF_LIB})
target_link_options(mmo_core PUBLIC "-Wl,-rpath,${MYSQLCLIENT_LIB_DIR}" "-Wl,-rpath,${PROTOBUF_LIB_DIR}")
target_compile_options(mmo_core PRIVATE -Wall -Wextra -Wpedantic)

add_executable(mmo_server app/main.cpp)
target_link_libraries(mmo_server PRIVATE mmo_core)

if(MMOSERVER_BUILD_TESTS)
    enable_testing()

    add_executable(protocol_test tests/protocol_test.cpp)
    target_link_libraries(protocol_test PRIVATE mmo_core)
    add_test(NAME protocol_test COMMAND protocol_test)

    add_executable(router_test tests/router_test.cpp)
    target_link_libraries(router_test PRIVATE mmo_core)
    add_test(NAME router_test COMMAND router_test)

    add_executable(matchmaking_test tests/matchmaking_test.cpp)
    target_link_libraries(matchmaking_test PRIVATE mmo_core)
    add_test(NAME matchmaking_test COMMAND matchmaking_test)

    add_executable(service_flow_test tests/service_flow_test.cpp)
    target_link_libraries(service_flow_test PRIVATE mmo_core)
    add_test(NAME service_flow_test COMMAND service_flow_test)

    add_executable(redis_storage_test tests/redis_storage_test.cpp)
    target_link_libraries(redis_storage_test PRIVATE mmo_core)
    add_test(NAME redis_storage_test COMMAND redis_storage_test)

    add_executable(kafka_event_test tests/kafka_event_test.cpp)
    target_link_libraries(kafka_event_test PRIVATE mmo_core)
    add_test(NAME kafka_event_test COMMAND kafka_event_test)
endif()
