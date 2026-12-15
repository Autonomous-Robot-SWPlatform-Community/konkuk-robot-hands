cmake_minimum_required(VERSION 3.5)
project(UnifiedLatencySubscriber LANGUAGES C)

# Find MicroXRCE-DDS-Client
find_package(microxrcedds_client REQUIRED)

# Allow specifying a single payload size or build all
if(NOT DEFINED PAYLOAD_SIZE)
    set(PAYLOAD_SIZES 16 32 64 128 256 512 1024 2048 4096 8192)
    message(STATUS "Building all payload size variants")
else()
    set(PAYLOAD_SIZES ${PAYLOAD_SIZE})
    message(STATUS "Building for single payload size: ${PAYLOAD_SIZE} bytes")
endif()

# Build for each payload size
foreach(SIZE ${PAYLOAD_SIZES})
    set(EXECUTABLE_NAME "LatencySubscriber${SIZE}")

    message(STATUS "Configuring LatencySubscriber for payload size ${SIZE} bytes")

    # Determine which source files to use
    if(SIZE EQUAL 64)
        set(LATENCY_SOURCE "../SimpleLatencyTest.c")
    else()
        set(LATENCY_SOURCE "../payload-${SIZE}/SimpleLatencyTest${SIZE}.c")
    endif()

    add_executable(${EXECUTABLE_NAME}
        LatencySubscriber.c
        ${LATENCY_SOURCE}
    )

    # Define payload size
    target_compile_definitions(${EXECUTABLE_NAME} PRIVATE
        PAYLOAD_SIZE=${SIZE}
    )

    # Include directories for header files
    if(SIZE EQUAL 64)
        target_include_directories(${EXECUTABLE_NAME} PRIVATE ..)
    else()
        target_include_directories(${EXECUTABLE_NAME} PRIVATE ../payload-${SIZE})
    endif()

    target_link_libraries(${EXECUTABLE_NAME} microxrcedds_client)

    # Set C99
    set_target_properties(${EXECUTABLE_NAME} PROPERTIES
        C_STANDARD 99
        C_STANDARD_REQUIRED ON
    )
endforeach()
