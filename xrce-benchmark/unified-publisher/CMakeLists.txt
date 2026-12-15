cmake_minimum_required(VERSION 3.16.3)

# Payload size must be provided as CMake variable
if(NOT DEFINED PAYLOAD_SIZE)
    set(PAYLOAD_SIZE 64)
    message(WARNING "PAYLOAD_SIZE not specified, defaulting to ${PAYLOAD_SIZE} bytes")
endif()

project(LatencyPublisher${PAYLOAD_SIZE} VERSION 1 LANGUAGES CXX)

# Find requirements
find_package(fastcdr REQUIRED)
find_package(fastrtps 2.12 REQUIRED)

# Set C++14
set(CMAKE_CXX_STANDARD 14)
set(CMAKE_CXX_STANDARD_REQUIRED ON)

message(STATUS "Configuring LatencyPublisher for payload size ${PAYLOAD_SIZE} bytes")

# Add executable
add_executable(LatencyPublisher${PAYLOAD_SIZE}
    LatencyPublisher.cpp
    SimpleLatencyTest${PAYLOAD_SIZE}.cxx
    SimpleLatencyTest${PAYLOAD_SIZE}PubSubTypes.cxx
)

# Set compile definition for payload size
target_compile_definitions(LatencyPublisher${PAYLOAD_SIZE} PRIVATE
    PAYLOAD_SIZE=${PAYLOAD_SIZE}
)

target_link_libraries(LatencyPublisher${PAYLOAD_SIZE} fastrtps fastcdr)