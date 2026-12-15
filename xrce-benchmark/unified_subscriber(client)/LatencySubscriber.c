// LatencySubscriber.c - XRCE Client Subscriber for Fast-DDS interoperability test
// Unified version supporting multiple payload sizes via PAYLOAD_SIZE compile-time definition
// Receives data from Fast-DDS Publisher and echoes back with preserved seqnum

#define _POSIX_C_SOURCE 199309L  // Enable POSIX clock functions

#include <uxr/client/client.h>
#include <ucdr/microcdr.h>

#include <stdio.h>
#include <string.h>
#include <stdlib.h>
#include <unistd.h>
#include <signal.h>
#include <time.h>
#include <stdint.h>

// Payload size configuration (default: 64 bytes)
#ifndef PAYLOAD_SIZE
#define PAYLOAD_SIZE 64
#endif

// Conditional header inclusion and type aliasing based on payload size
#if PAYLOAD_SIZE == 16
    #include "SimpleLatencyTest16.h"
    typedef LatencyData16 LatencyData;
    #define LatencyData_serialize_topic LatencyData16_serialize_topic
    #define LatencyData_deserialize_topic LatencyData16_deserialize_topic
    #define LatencyData_size_of_topic LatencyData16_size_of_topic
    #define LATENCY_DATA_TYPE_NAME "LatencyData16"
#elif PAYLOAD_SIZE == 32
    #include "SimpleLatencyTest32.h"
    typedef LatencyData32 LatencyData;
    #define LatencyData_serialize_topic LatencyData32_serialize_topic
    #define LatencyData_deserialize_topic LatencyData32_deserialize_topic
    #define LatencyData_size_of_topic LatencyData32_size_of_topic
    #define LATENCY_DATA_TYPE_NAME "LatencyData32"
#elif PAYLOAD_SIZE == 64
    #include "SimpleLatencyTest.h"
    // Default type name is already LatencyData
    #define LATENCY_DATA_TYPE_NAME "LatencyData"
#elif PAYLOAD_SIZE == 128
    #include "SimpleLatencyTest128.h"
    typedef LatencyData128 LatencyData;
    #define LatencyData_serialize_topic LatencyData128_serialize_topic
    #define LatencyData_deserialize_topic LatencyData128_deserialize_topic
    #define LatencyData_size_of_topic LatencyData128_size_of_topic
    #define LATENCY_DATA_TYPE_NAME "LatencyData128"
#elif PAYLOAD_SIZE == 256
    #include "SimpleLatencyTest256.h"
    typedef LatencyData256 LatencyData;
    #define LatencyData_serialize_topic LatencyData256_serialize_topic
    #define LatencyData_deserialize_topic LatencyData256_deserialize_topic
    #define LatencyData_size_of_topic LatencyData256_size_of_topic
    #define LATENCY_DATA_TYPE_NAME "LatencyData256"
#elif PAYLOAD_SIZE == 512
    #include "SimpleLatencyTest512.h"
    typedef LatencyData512 LatencyData;
    #define LatencyData_serialize_topic LatencyData512_serialize_topic
    #define LatencyData_deserialize_topic LatencyData512_deserialize_topic
    #define LatencyData_size_of_topic LatencyData512_size_of_topic
    #define LATENCY_DATA_TYPE_NAME "LatencyData512"
#elif PAYLOAD_SIZE == 1024
    #include "SimpleLatencyTest1024.h"
    typedef LatencyData1024 LatencyData;
    #define LatencyData_serialize_topic LatencyData1024_serialize_topic
    #define LatencyData_deserialize_topic LatencyData1024_deserialize_topic
    #define LatencyData_size_of_topic LatencyData1024_size_of_topic
    #define LATENCY_DATA_TYPE_NAME "LatencyData1024"
#elif PAYLOAD_SIZE == 2048
    #include "SimpleLatencyTest2048.h"
    typedef LatencyData2048 LatencyData;
    #define LatencyData_serialize_topic LatencyData2048_serialize_topic
    #define LatencyData_deserialize_topic LatencyData2048_deserialize_topic
    #define LatencyData_size_of_topic LatencyData2048_size_of_topic
    #define LATENCY_DATA_TYPE_NAME "LatencyData2048"
#elif PAYLOAD_SIZE == 4096
    #include "SimpleLatencyTest4096.h"
    typedef LatencyData4096 LatencyData;
    #define LatencyData_serialize_topic LatencyData4096_serialize_topic
    #define LatencyData_deserialize_topic LatencyData4096_deserialize_topic
    #define LatencyData_size_of_topic LatencyData4096_size_of_topic
    #define LATENCY_DATA_TYPE_NAME "LatencyData4096"
#elif PAYLOAD_SIZE == 8192
    #include "SimpleLatencyTest8192.h"
    typedef LatencyData8192 LatencyData;
    #define LatencyData_serialize_topic LatencyData8192_serialize_topic
    #define LatencyData_deserialize_topic LatencyData8192_deserialize_topic
    #define LatencyData_size_of_topic LatencyData8192_size_of_topic
    #define LATENCY_DATA_TYPE_NAME "LatencyData8192"
#else
    #error "Unsupported PAYLOAD_SIZE. Supported sizes: 16, 32, 64, 128, 256, 512, 1024, 2048, 4096, 8192"
#endif

#define STREAM_HISTORY  32
#define BUFFER_SIZE     UXR_CONFIG_UDP_TRANSPORT_MTU * STREAM_HISTORY

// Global state
static bool g_running = true;
static uxrSession* g_session = NULL;
static uxrStreamId g_reliable_out;
static uxrStreamId g_reliable_in;

// Entity IDs
static uxrObjectId g_participant_id;
static uxrObjectId g_data_sub_topic_id;     // For receiving data from Publisher
static uxrObjectId g_data_pub_topic_id;     // For sending echo responses
static uxrObjectId g_subscriber_id;
static uxrObjectId g_publisher_id;
static uxrObjectId g_data_reader_id;        // Data reader
static uxrObjectId g_data_writer_id;        // Echo data writer

// Configuration
static uint32_t g_topic_seed = 80;  // Topic name seed - should match Fast-DDS Publisher

// Statistics
static uint32_t g_samples_received = 0;
static uint32_t g_samples_echoed = 0;

// Signal handler
void signal_handler(int signum) {
    (void)signum;
    printf("\nShutdown signal received. Stopping...\n");
    g_running = false;
}

// Get current time in nanoseconds for bounce time calculation
uint64_t get_time_ns() {
    struct timespec ts;
    clock_gettime(CLOCK_MONOTONIC, &ts);
    return ts.tv_sec * 1000000000ULL + ts.tv_nsec;
}

// Data callback - handles latency data from Fast-DDS Publisher and sends echo
void on_latency_data(uxrSession* session, uxrObjectId object_id, uint16_t request_id,
                     uxrStreamId stream_id, struct ucdrBuffer* ub, uint16_t length, void* args) {
    (void)object_id; (void)request_id; (void)stream_id; (void)length; (void)args;

    LatencyData received_data;
    if (LatencyData_deserialize_topic(ub, &received_data)) {
        g_samples_received++;
        // printf("RX: seqnum=%u, bounce=%u, payload_size=%zu [%u bytes]\n", 
        //        received_data.seqnum, received_data.bounce, sizeof(received_data.payload), length);
        
        received_data.bounce = 0;
        
        
        // Use received_data directly as echo (no copying needed)
        // seqnum and payload are already preserved
        
        // Send echo response immediately using received_data directly
        ucdrBuffer echo_ub;
        uint32_t topic_size = LatencyData_size_of_topic(&received_data, 0);

        if (uxr_prepare_output_stream(session, g_reliable_out, g_data_writer_id, &echo_ub, topic_size)) {
            if (LatencyData_serialize_topic(&echo_ub, &received_data)) {
                g_samples_echoed++;
                
                // Send immediately without waiting for main loop
                uxr_flash_output_streams(session);
                
                //printf("TX: echo seqnum=%u, bounce=%u [%u bytes]\n", 
                  //     received_data.seqnum, received_data.bounce, topic_size);
            } else {
                //printf("ERROR: Failed to serialize echo data\n");
            }
        } else {
            //printf("ERROR: Failed to prepare output stream for echo\n");
        }
    } else {
        printf("ERROR: Failed to deserialize latency data (length=%u)\n", length);
        
        // Debug: Print raw data
        // printf("Raw data dump (first 16 bytes): ");
        // uint8_t* raw = (uint8_t*)ub->iterator;
        // for (int i = 0; i < 16 && i < length; i++) {
        //     printf("%02x ", raw[i]);
        // }
        // printf("\n");
    }
}

// Create all entities at startup
bool create_entities(uxrSession* session) {
    char data_sub_topic[256], data_pub_topic[256];
    
    // Topic names - using fixed seed to match Fast-DDS Publisher pattern
    // Publisher sends on PUB2SUB, we receive on PUB2SUB
    // Publisher receives on SUB2PUB, we send on SUB2PUB  
    snprintf(data_sub_topic, sizeof(data_sub_topic), "LatencyTest_%u_PUB2SUB", g_topic_seed);
    snprintf(data_pub_topic, sizeof(data_pub_topic), "LatencyTest_%u_SUB2PUB", g_topic_seed);
    
    printf("Creating entities...\n");
    printf("  Payload size: %d bytes\n", PAYLOAD_SIZE);
    printf("  Data type: %s\n", LATENCY_DATA_TYPE_NAME);
    printf("  SUB topic (receive): %s\n", data_sub_topic);
    printf("  PUB topic (echo): %s\n", data_pub_topic);
    
    // Create participant (domain 0) - Use PID-based unique Object IDs (supports up to 500+ processes)
    uint16_t process_id = (getpid() % 500) + 1;  // 1-500 범위 지원
    uint16_t base_id = process_id * 8;  // 8, 16, 24, 32... (각 프로세스당 8개 ID 할당)
    printf("  Topic seed: %u, Process ID: %u, Base ID: %u (PID: %d)\n", g_topic_seed, process_id, base_id, getpid());
    g_participant_id = uxr_object_id(base_id + 1, UXR_PARTICIPANT_ID);
    
    // Use unique participant name based on actual process PID
    char participant_xml[512];
    snprintf(participant_xml, sizeof(participant_xml),
            "<dds>"
            "<participant>"
            "<rtps>"
            "<name>LatencySubscriber_XRCE_%d</name>"
            "</rtps>"
            "</participant>"
            "</dds>", getpid());
    uint16_t participant_req = uxr_buffer_create_participant_xml(session, g_reliable_out, g_participant_id, 0, participant_xml, UXR_REPLACE);
    
    // Create topics with unique Object IDs (각 프로세스별로 16개씩 블록 할당)
    g_data_sub_topic_id = uxr_object_id(base_id + 2, UXR_TOPIC_ID);
    char data_sub_topic_xml[512];
    snprintf(data_sub_topic_xml, sizeof(data_sub_topic_xml),
            "<dds>"
            "<topic>"
            "<name>%s</name>"
            "<dataType>%s</dataType>"
            "</topic>"
            "</dds>", data_sub_topic, LATENCY_DATA_TYPE_NAME);
    uint16_t data_sub_topic_req = uxr_buffer_create_topic_xml(session, g_reliable_out, g_data_sub_topic_id, g_participant_id, data_sub_topic_xml, UXR_REPLACE);
    
    g_data_pub_topic_id = uxr_object_id(base_id + 3, UXR_TOPIC_ID);
    char data_pub_topic_xml[512];
    snprintf(data_pub_topic_xml, sizeof(data_pub_topic_xml),
            "<dds>"
            "<topic>"
            "<name>%s</name>"
            "<dataType>%s</dataType>"
            "</topic>"
            "</dds>", data_pub_topic, LATENCY_DATA_TYPE_NAME);
    uint16_t data_pub_topic_req = uxr_buffer_create_topic_xml(session, g_reliable_out, g_data_pub_topic_id, g_participant_id, data_pub_topic_xml, UXR_REPLACE);
    
    // Create publisher and subscriber with unique Object IDs
    g_publisher_id = uxr_object_id(base_id + 4, UXR_PUBLISHER_ID);
    const char* publisher_xml = "<dds><publisher></publisher></dds>";
    uint16_t publisher_req = uxr_buffer_create_publisher_xml(session, g_reliable_out, g_publisher_id, g_participant_id, publisher_xml, UXR_REPLACE);
    
    g_subscriber_id = uxr_object_id(base_id + 5, UXR_SUBSCRIBER_ID);
    const char* subscriber_xml = "<dds><subscriber></subscriber></dds>";
    uint16_t subscriber_req = uxr_buffer_create_subscriber_xml(session, g_reliable_out, g_subscriber_id, g_participant_id, subscriber_xml, UXR_REPLACE);
    
    // Create DataWriter (for echo responses) - RELIABLE to match Fast-DDS
    g_data_writer_id = uxr_object_id(base_id + 6, UXR_DATAWRITER_ID);
    char data_writer_xml[1024];
    snprintf(data_writer_xml, sizeof(data_writer_xml),
            "<dds>"
            "<data_writer>"
            "<topic>"
            "<kind>NO_KEY</kind>"
            "<name>%s</name>"
            "<dataType>%s</dataType>"
            "</topic>"
            "<qos>"
            "<reliability><kind>RELIABLE</kind></reliability>"
            "</qos>"
            "</data_writer>"
            "</dds>", data_pub_topic, LATENCY_DATA_TYPE_NAME);
    uint16_t data_writer_req = uxr_buffer_create_datawriter_xml(session, g_reliable_out, g_data_writer_id, g_publisher_id, data_writer_xml, UXR_REPLACE);
    
    // Create DataReader (for receiving latency data) - RELIABLE to match Fast-DDS
    g_data_reader_id = uxr_object_id(base_id + 7, UXR_DATAREADER_ID);
    char data_reader_xml[1024];
    snprintf(data_reader_xml, sizeof(data_reader_xml),
            "<dds>"
            "<data_reader>"
            "<topic>"
            "<kind>NO_KEY</kind>"
            "<name>%s</name>"
            "<dataType>%s</dataType>"
            "</topic>"
            "<qos>"
            "<reliability><kind>RELIABLE</kind></reliability>"
            "</qos>"
            "</data_reader>"
            "</dds>", data_sub_topic, LATENCY_DATA_TYPE_NAME);
    uint16_t data_reader_req = uxr_buffer_create_datareader_xml(session, g_reliable_out, g_data_reader_id, g_subscriber_id, data_reader_xml, UXR_REPLACE);
    
    // Send all creation requests and wait for responses
    uint8_t status[7];
    uint16_t requests[7] = {
        participant_req, data_sub_topic_req, data_pub_topic_req,
        publisher_req, subscriber_req, data_writer_req, data_reader_req
    };
    
    uxr_run_session_until_all_status(session, 2000, requests, status, 7);
    
    printf("Entity creation status:\n");
    printf("  Participant: %d\n", status[0]);
    printf("  SUB topic: %d\n", status[1]);
    printf("  PUB topic: %d\n", status[2]);
    printf("  Publisher: %d\n", status[3]);
    printf("  Subscriber: %d\n", status[4]);
    printf("  Data Writer: %d\n", status[5]);
    printf("  Data Reader: %d\n", status[6]);
    
    // Check if all entities were created successfully
    for (int i = 0; i < 7; i++) {
        if (status[i] != UXR_STATUS_OK && status[i] != UXR_STATUS_OK_MATCHED) {
            printf("ERROR: Failed to create entity %d (status: %d)\n", i, status[i]);
            return false;
        }
    }
    
    // Request data from the latency topic
    uxrDeliveryControl delivery_control = {0};
    delivery_control.max_samples = UXR_MAX_SAMPLES_UNLIMITED;
    uxr_buffer_request_data(session, g_reliable_out, g_data_reader_id, g_reliable_in, &delivery_control);
    
    printf("All entities created successfully!\n");
    return true;
}

int main(int argc, char** argv) {
    // Setup signal handlers
    signal(SIGINT, signal_handler);
    signal(SIGTERM, signal_handler);
    
    // Parse arguments
    char* agent_ip = (argc > 1) ? argv[1] : "127.0.0.1";
    char* agent_port = (argc > 2) ? argv[2] : "2018";
    if (argc > 3) {
        g_topic_seed = atoi(argv[3]);  // Allow topic seed override
    }
    
    printf("XRCE Latency Subscriber (Unified - Payload: %d bytes)\n", PAYLOAD_SIZE);
    printf("======================================================\n");
    printf("Agent: %s:%s\n", agent_ip, agent_port);
    printf("Topic seed: %u (PID: %d)\n", g_topic_seed, getpid());
    printf("======================================================\n");

    // Transport
    uxrUDPTransport transport;
    if (!uxr_init_udp_transport(&transport, UXR_IPv4, agent_ip, agent_port)) {
        printf("ERROR: Failed to create transport\n");
        return 1;
    }

    // Session with unique session ID based on process PID
    uxrSession session;
    uint32_t session_key = 0xAABB0000 | (getpid() & 0xFFFF);  // Unique session key per process
    uxr_init_session(&session, &transport.comm, session_key);
    printf("Using session key: 0x%08X\n", session_key);
    uxr_set_topic_callback(&session, on_latency_data, NULL);
    if (!uxr_create_session(&session)) {
        printf("ERROR: Failed to create session\n");
        return 1;
    }
    
    g_session = &session;
    printf("Session created successfully\n");

    // Streams
    uint8_t output_reliable_stream_buffer[BUFFER_SIZE];
    g_reliable_out = uxr_create_output_reliable_stream(&session, output_reliable_stream_buffer, BUFFER_SIZE, STREAM_HISTORY);

    uint8_t input_reliable_stream_buffer[BUFFER_SIZE];
    g_reliable_in = uxr_create_input_reliable_stream(&session, input_reliable_stream_buffer, BUFFER_SIZE, STREAM_HISTORY);
    
    printf("Reliable streams created\n");

    // Create all entities
    if (!create_entities(&session)) {
        printf("ERROR: Failed to create entities\n");
        uxr_delete_session(&session);
        uxr_close_udp_transport(&transport);
        return 1;
    }

    printf("\n=== Ready for latency test ===\n");
    printf("Waiting for data from Fast-DDS Publisher...\n");
    printf("Will echo back with preserved seqnum for latency measurement\n");
    printf("==============================\n\n");

    // Main loop - wait for latency data and send echoes
    while (g_running) {
        uxr_run_session_time(&session, 0);  // Reduced from 100ms to 1ms for faster response
    }

    // Print final statistics
    printf("\n=== XRCE Latency Subscriber Statistics ===\n");
    printf("Samples received: %u\n", g_samples_received);
    printf("Samples echoed: %u\n", g_samples_echoed);
    printf("Echo success rate: %.2f%%\n", 
           g_samples_received > 0 ? (g_samples_echoed * 100.0 / g_samples_received) : 0.0);
    printf("=========================================\n");

    // Cleanup
    uxr_delete_session(&session);
    uxr_close_udp_transport(&transport);
    
    return 0;
}