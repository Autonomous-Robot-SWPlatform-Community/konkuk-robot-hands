// LatencyPublisher.cpp - Unified Fast-DDS Publisher for all payload sizes
// Measures latency by sending data and receiving echo responses
// Compile-time payload size selection via PAYLOAD_SIZE macro

// Macro magic for payload-size specific type names
#ifndef PAYLOAD_SIZE
#define PAYLOAD_SIZE 64
#endif

#define STRINGIFY(x) #x
#define TOSTRING(x) STRINGIFY(x)
#define CONCAT(a, b) a##b
#define CONCAT3(a, b, c) a##b##c

// Create type names: LatencyData64, LatencyData128, etc.
#define LATENCY_DATA_TYPE CONCAT(LatencyData, PAYLOAD_SIZE)
#define LATENCY_PUBSUB_TYPE CONCAT3(LatencyData, PAYLOAD_SIZE, PubSubType)

// Create header file names: "SimpleLatencyTest64.h", etc.
#define HEADER_FILE(size) TOSTRING(CONCAT(SimpleLatencyTest, size).h)
#define PUBSUB_HEADER_FILE(size) TOSTRING(CONCAT3(SimpleLatencyTest, size, PubSubTypes).h)

#include <fastdds/dds/domain/DomainParticipant.hpp>
#include <fastdds/dds/domain/DomainParticipantFactory.hpp>
#include <fastdds/dds/publisher/DataWriter.hpp>
#include <fastdds/dds/publisher/DataWriterListener.hpp>
#include <fastdds/dds/publisher/Publisher.hpp>
#include <fastdds/dds/publisher/qos/DataWriterQos.hpp>
#include <fastdds/dds/subscriber/DataReader.hpp>
#include <fastdds/dds/subscriber/DataReaderListener.hpp>
#include <fastdds/dds/subscriber/Subscriber.hpp>
#include <fastdds/dds/subscriber/qos/DataReaderQos.hpp>
#include <fastdds/dds/topic/TypeSupport.hpp>
#include <fastrtps/types/DynamicPubSubType.h>
#include <fastrtps/rtps/resources/ResourceManagement.h>

#include <chrono>
#include <iostream>
#include <thread>
#include <vector>
#include <numeric>
#include <signal.h>
#include <mutex>
#include <condition_variable>
#include <fstream>

// Include payload-specific headers using macros
#include HEADER_FILE(PAYLOAD_SIZE)
#include PUBSUB_HEADER_FILE(PAYLOAD_SIZE)

using namespace eprosima::fastdds::dds;
using namespace eprosima::fastrtps::rtps;

class LatencyPublisher
{
private:
    DomainParticipant* participant_;
    Publisher* publisher_;
    Subscriber* subscriber_;
    Topic* pub_topic_;      // For sending data 
    Topic* sub_topic_;      // For receiving echoes
    DataWriter* writer_;
    DataReader* reader_;
    TypeSupport type_;
    
    // Test configuration
    uint32_t pid_;
    uint32_t samples_;
    uint32_t current_seq_;
    bool reliable_;
    bool running_;
    uint32_t subscribers_;  // Number of expected subscribers

    // Statistics
    std::vector<double> latencies_;
    uint32_t sent_count_;
    uint32_t received_count_;
    uint32_t echo_count_;  // Echo count for current sample

    // CSV export
    std::string raw_data_file_;
    uint32_t raw_sample_count_;

    // Timing
    std::chrono::steady_clock::time_point start_time_;
    std::chrono::steady_clock::time_point end_time_;
    std::chrono::duration<double, std::micro> overhead_time_;
    
    // Event-based synchronization
    std::mutex mutex_;
    std::condition_variable echo_cv_;
    std::condition_variable discovery_cv_;
    bool waiting_for_echo_;

    // Use macro-generated type names
    LATENCY_DATA_TYPE out_data_;
    LATENCY_DATA_TYPE in_data_;

public:
    class DataWriterListener : public eprosima::fastdds::dds::DataWriterListener
    {
        LatencyPublisher* publisher_;
        
    public:
        DataWriterListener(LatencyPublisher* pub) : publisher_(pub), matched_(0) {}
        
        void on_publication_matched(DataWriter*, const eprosima::fastdds::dds::PublicationMatchedStatus& info) override
        {
            if (info.current_count_change == 1)
            {
                matched_ = info.total_count;
                // std::cout << "Publisher matched! Total: " << matched_ << std::endl;
                publisher_->discovery_cv_.notify_one();
            }
            else if (info.current_count_change == -1)
            {
                matched_ = info.total_count;
                // std::cout << "Publisher unmatched. Total: " << matched_ << std::endl;
            }
        }
        
        int32_t get_matches() const { return matched_; }
        
    private:
        int32_t matched_;
    };
    
    class DataReaderListener : public eprosima::fastdds::dds::DataReaderListener
    {
        LatencyPublisher* publisher_;
        int32_t matched_;
        
    public:
        DataReaderListener(LatencyPublisher* pub) : publisher_(pub), matched_(0) {}
        
        void on_data_available(DataReader* reader) override
        {
            SampleInfo info;
            // 멤버 변수로 직접 받아서 복사 최소화
            if (reader->take_next_sample(&publisher_->in_data_, &info) == ReturnCode_t::RETCODE_OK
                && info.valid_data)
            {
                // 수신 시간을 즉시 기록 (타이밍 정확도 향상)
                auto end_time = std::chrono::steady_clock::now();
                publisher_->process_echo_internal_fast(end_time);
                publisher_->echo_cv_.notify_one();
            }
        }
        
        void on_subscription_matched(DataReader*, const SubscriptionMatchedStatus& info) override
        {
            if (info.current_count_change == 1)
            {
                matched_ = info.total_count;
                // std::cout << "Subscriber matched! Total: " << matched_ << std::endl;
                publisher_->discovery_cv_.notify_one();
            }
            else if (info.current_count_change == -1)
            {
                matched_ = info.total_count;
                // std::cout << "Subscriber unmatched. Total: " << matched_ << std::endl;
            }
        }
        
        int32_t get_matches() const { return matched_; }
    };
    
    DataWriterListener writer_listener_;
    DataReaderListener reader_listener_;

    LatencyPublisher(uint32_t subscribers = 1, uint32_t samples = 100, const std::string& csv_file = "") 
        : participant_(nullptr)
        , publisher_(nullptr) 
        , subscriber_(nullptr)
        , pub_topic_(nullptr)
        , sub_topic_(nullptr)
        , writer_(nullptr)
        , reader_(nullptr)
        , pid_(80)  // Fixed PID for consistent topic naming
        , samples_(samples)
        , current_seq_(0)
        , reliable_(true)
        , running_(true)
        , subscribers_(subscribers)
        , sent_count_(0)
        , received_count_(0)
        , echo_count_(0)
        , raw_data_file_(csv_file)
        , raw_sample_count_(0)
        , waiting_for_echo_(false)
        , writer_listener_(this)
        , reader_listener_(this)
    {
        // Use macro-generated type name
        type_.reset(new LATENCY_PUBSUB_TYPE());
    }

    ~LatencyPublisher()
    {
        if (participant_ != nullptr)
        {
            participant_->delete_contained_entities();
            DomainParticipantFactory::get_instance()->delete_participant(participant_);
        }
    }

    bool init()
    {
        // Create participant with default QoS
        participant_ = DomainParticipantFactory::get_instance()->create_participant(0, PARTICIPANT_QOS_DEFAULT);
        if (participant_ == nullptr)
        {
            std::cerr << "ERROR: Failed to create participant" << std::endl;
            return false;
        }

        // Register type
        type_.register_type(participant_);

        // Create topics
        std::string pub_topic_name = "LatencyTest_" + std::to_string(pid_) + "_PUB2SUB";
        std::string sub_topic_name = "LatencyTest_" + std::to_string(pid_) + "_SUB2PUB";
        
        pub_topic_ = participant_->create_topic(pub_topic_name, type_.get_type_name(), TOPIC_QOS_DEFAULT);
        sub_topic_ = participant_->create_topic(sub_topic_name, type_.get_type_name(), TOPIC_QOS_DEFAULT);
        
        if (pub_topic_ == nullptr || sub_topic_ == nullptr)
        {
            std::cerr << "ERROR: Failed to create topics" << std::endl;
            return false;
        }

        // Create publisher and subscriber
        publisher_ = participant_->create_publisher(PUBLISHER_QOS_DEFAULT);
        subscriber_ = participant_->create_subscriber(SUBSCRIBER_QOS_DEFAULT);
        
        if (publisher_ == nullptr || subscriber_ == nullptr)
        {
            std::cerr << "ERROR: Failed to create pub/sub" << std::endl;
            return false;
        }

        // Configure QoS (공식 코드 방식과 동일하게)
        DataWriterQos wqos = DATAWRITER_QOS_DEFAULT;
        DataReaderQos rqos = DATAREADER_QOS_DEFAULT;

        if (reliable_)
        {
            wqos.reliability().kind = RELIABLE_RELIABILITY_QOS;
            rqos.reliability().kind = RELIABLE_RELIABILITY_QOS;

            // 공식 코드처럼 Heartbeat period 설정 (Reliable 성능 최적화)
            RTPSReliableWriterQos rw_qos;
            rw_qos.times.heartbeatPeriod.seconds = 0;
            rw_qos.times.heartbeatPeriod.nanosec = 100000000;  // 100ms
            wqos.reliable_writer_qos(rw_qos);
        }
        else
        {
            wqos.reliability().kind = BEST_EFFORT_RELIABILITY_QOS;
            rqos.reliability().kind = BEST_EFFORT_RELIABILITY_QOS;
        }

        // 공식 코드처럼 memory policy 설정 (성능 최적화)
        wqos.endpoint().history_memory_policy = MemoryManagementPolicy::PREALLOCATED_WITH_REALLOC_MEMORY_MODE;
        rqos.endpoint().history_memory_policy = MemoryManagementPolicy::PREALLOCATED_WITH_REALLOC_MEMORY_MODE;

        // Durability는 기본값 사용 (공식 코드와 동일)
        // - DataWriterQos 기본값: TRANSIENT_LOCAL_DURABILITY_QOS
        // - DataReaderQos 기본값: VOLATILE_DURABILITY_QOS

        // Create writer and reader with listeners
        writer_ = publisher_->create_datawriter(pub_topic_, wqos, &writer_listener_);
        reader_ = subscriber_->create_datareader(sub_topic_, rqos, &reader_listener_);
        
        if (writer_ == nullptr || reader_ == nullptr)
        {
            std::cerr << "ERROR: Failed to create writer/reader" << std::endl;
            return false;
        }

        std::cout << "LatencyPublisher initialized successfully" << std::endl;
        std::cout << "Payload size: " << PAYLOAD_SIZE << " bytes" << std::endl;
        std::cout << "PUB topic: " << pub_topic_name << std::endl;
        std::cout << "SUB topic: " << sub_topic_name << std::endl;
        std::cout << "Reliability: " << (reliable_ ? "RELIABLE" : "BEST_EFFORT") << std::endl;
        
        return true;
    }
    
    int32_t total_matches() const
    {
        return writer_listener_.get_matches() + reader_listener_.get_matches();
    }

    void wait_for_discovery()
    {
        std::cout << "Waiting for discovery..." << std::endl;
        std::cout << "Expected matches: " << (2 * subscribers_) << " (writer: " << subscribers_ << " + reader: " << subscribers_ << ")" << std::endl;
        
        // Wait for required matches using condition variable  
        std::unique_lock<std::mutex> lock(mutex_);
        discovery_cv_.wait(lock, [this] { 
            return total_matches() >= (2 * subscribers_) || !running_; 
        });
        
        if (running_)
        {
            std::cout << "Discovery complete! Writer matches: " << writer_listener_.get_matches() 
                      << ", Reader matches: " << reader_listener_.get_matches() << std::endl;
        }
        else
        {
            std::cout << "Shutdown requested during discovery" << std::endl;
        }
    }

    void run_test()
    {
        std::cout << "\n=== Starting Latency Test ===" << std::endl;
        std::cout << "Samples: " << samples_ << std::endl;
        std::cout << "Payload size: " << sizeof(out_data_.payload()) << " bytes" << std::endl;
        std::cout << "==============================\n" << std::endl;

        // Calibrate overhead (공식 코드 방식)
        start_time_ = std::chrono::steady_clock::now();
        for (int i = 0; i < 1000; ++i)
        {
            end_time_ = std::chrono::steady_clock::now();
        }
        overhead_time_ = std::chrono::duration<double, std::micro>(end_time_ - start_time_) / 1001;
        std::cout << "Overhead " << overhead_time_.count() << " us" << std::endl;

        latencies_.reserve(samples_);

        for (uint32_t i = 1; i <= samples_ && running_; ++i)
        {
            // Reset echo state for this sample
            {
                std::lock_guard<std::mutex> lock(mutex_);
                current_seq_ = i;
                echo_count_ = 0;
                waiting_for_echo_ = true;
            }
            
            out_data_.seqnum(current_seq_);
            out_data_.bounce(0);  // Will be set by subscriber
            
            // Record send time
            start_time_ = std::chrono::steady_clock::now();
            
            // Send data
            ReturnCode_t ret = writer_->write(&out_data_);
         

            sent_count_++;


            // Wait for echoes using condition variable (event-based)
            std::unique_lock<std::mutex> lock(mutex_);
            bool received_all = echo_cv_.wait_for(lock, 
                std::chrono::milliseconds(100),  // 같은 타임아웃
                [this] { return echo_count_ >= subscribers_ || !running_; });
            
            waiting_for_echo_ = false;
        }
        
        // Graceful shutdown: Allow system to stabilize before cleanup
        std::cout << "\nTest completed. Waiting for system stabilization..." << std::endl;
        std::this_thread::sleep_for(std::chrono::milliseconds(500));
        std::cout << "System stabilization complete." << std::endl;

        // 첫 샘플 제외 (공식 코드 방식 - 캐시 워밍업 등으로 부정확함)
        if (!latencies_.empty())
        {
            latencies_.erase(latencies_.begin());
            std::cout << "Dropped first sample (warmup)" << std::endl;
        }

        print_results();
    }

    void process_echo_internal_fast(const std::chrono::steady_clock::time_point& end_time)
    {
        if (!waiting_for_echo_)
        {
            return;
        }

        if (in_data_.seqnum() != out_data_.seqnum())
        {
            // Sequence number mismatch - old echo
            received_count_++;
        }
        else
        {
            if (out_data_.seqnum() != 0)
            {
                // Bounce time은 이제 항상 0이므로 빼지 않아도 됨
                // (Subscriber에서 bounce를 0으로 설정하기 때문)

                // Calculate round-trip time and divide by 2 for one-way latency
                auto roundtrip = std::chrono::duration<double, std::micro>(end_time - start_time_) / 2.0;

                // 공식 코드처럼 overhead 제거
                roundtrip -= overhead_time_;

                if (roundtrip.count() > 0)
                {
                    latencies_.push_back(roundtrip.count());
                    out_data_.seqnum(0);  // Reset seqnum to ignore subsequent echoes
                }
            }

            // Count all valid echoes for success rate
            received_count_++;
        }

        // Increment echo count for this sample
        echo_count_++;
    }


    // process_echo_internal 함수 제거됨 - process_echo_internal_fast만 사용

    void print_results()
    {
        std::cout << "\n=== Latency Test Results ===" << std::endl;
        std::cout << "Samples sent: " << sent_count_ << std::endl;
        std::cout << "Expected echoes: " << (sent_count_ * subscribers_) << " (" << sent_count_ << " samples x " << subscribers_ << " subscribers)" << std::endl;
        std::cout << "Echoes received: " << received_count_ << std::endl;
        std::cout << "Success rate: " << (sent_count_ > 0 ? (received_count_ * 100.0 / (sent_count_ * subscribers_)) : 0) << "%" << std::endl;
        
        if (!latencies_.empty())
        {
            double mean = std::accumulate(latencies_.begin(), latencies_.end(), 0.0) / latencies_.size();
            
            std::sort(latencies_.begin(), latencies_.end());
            double median = latencies_[latencies_.size() / 2];
            double min_lat = latencies_.front();
            double max_lat = latencies_.back();
            
            std::cout << "Latency statistics (microseconds):" << std::endl;
            std::cout << "  Mean: " << mean << std::endl;
            std::cout << "  Median: " << median << std::endl;
            std::cout << "  Min: " << min_lat << std::endl;
            std::cout << "  Max: " << max_lat << std::endl;
        }
        std::cout << "============================" << std::endl;
        
        // Export raw data to CSV if requested
        export_raw_data();
    }

    void export_raw_data()
    {
        if (raw_data_file_.empty() || latencies_.empty()) return;
        
        std::ofstream data_file;
        data_file.open(raw_data_file_, std::fstream::app);  // append mode
        
        if (!data_file.is_open())
        {
            std::cerr << "ERROR: Failed to open CSV file: " << raw_data_file_ << std::endl;
            return;
        }
        
        uint32_t payload_size = sizeof(out_data_.payload());
        
        for (const auto& latency : latencies_)
        {
            data_file << ++raw_sample_count_ << "," << payload_size << "," << latency << std::endl;
        }
        
        data_file.close();
        std::cout << "Exported " << latencies_.size() << " raw samples to: " << raw_data_file_ << std::endl;
    }

    void stop() { running_ = false; }
};

static LatencyPublisher* g_publisher = nullptr;

void signal_handler(int signum)
{
    std::cout << "\nShutdown signal received (" << signum << ")" << std::endl;
    if (g_publisher != nullptr)
    {
        g_publisher->stop();
    }
}

int main(int argc, char** argv)
{
    // Setup signal handler
    signal(SIGINT, signal_handler);
    signal(SIGTERM, signal_handler);
    
    // Parse arguments
    uint32_t samples = (argc > 1) ? std::atoi(argv[1]) : 1000;
    uint32_t subscribers = (argc > 2) ? std::atoi(argv[2]) : 1;
    std::string csv_file = (argc > 3) ? argv[3] : "";
    
    std::cout << "Fast-DDS Latency Publisher (Unified Version)" << std::endl;
    std::cout << "=====================================================" << std::endl;
    std::cout << "Payload size: " << PAYLOAD_SIZE << " bytes" << std::endl;
    std::cout << "Samples: " << samples << std::endl;
    std::cout << "Subscribers: " << subscribers << std::endl;
    if (!csv_file.empty()) {
        std::cout << "CSV output: " << csv_file << std::endl;
    }
    std::cout << "=====================================================" << std::endl;

    LatencyPublisher publisher(subscribers, samples, csv_file);
    g_publisher = &publisher;
    
    if (!publisher.init())
    {
        std::cerr << "Failed to initialize publisher" << std::endl;
        return 1;
    }

    publisher.wait_for_discovery();
    publisher.run_test();

    return 0;
}