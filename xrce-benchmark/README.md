# Konkuk-FastDDS-XrceDDS-Benchmark

Latency benchmark tool for measuring DDS-XRCE communication between **Fast-DDS Publisher** and **Micro-XRCE-DDS Client**.

---

## Overview

DDS (Data Distribution Service) and XRCE-DDS protocol-based distributed systems exhibit varying communication performance depending on payload sizes and client counts.  
Accurate latency measurement in real environments is essential for system optimization.

This tool precisely measures bidirectional communication latency between Fast-DDS Publisher and Micro-XRCE-DDS Client at microsecond resolution, supporting **10 payload sizes (16B–8192B)** and **multi-client environments (1–1024 clients)**.  
The unified source code structure using compile-time macros enhances maintainability and enables efficient automation of large-scale tests, with CSV result collection for post-analysis.

---

## Key Features

- **Round-Trip Latency Measurement**  
  Publisher sends data and receives echo from Subscriber, calculating one-way latency via RTT/2 (microsecond precision)

- **Multi-Payload Support**  
  Single unified source code supports 10 payload sizes (16B–8192B) via compile-time macros

- **Statistics and CSV Export**  
  Real-time statistics (Mean, Median, Min, Max) and raw data CSV output

---

## Requirements

- Fast-DDS library (fastrtps 2.12+, fastcdr)
- Micro-XRCE-DDS Client / Agent
- fastddsgen code generator
- CMake 3.5+
- gcc/g++ or cross-compilation toolchain (for ARM64, e.g., Jetson)

---

## Project Structure

```
├── unified-publisher/
│   ├── LatencyPublisher.cpp      # Fast-DDS Publisher (macro-based unified code)
│   ├── CMakeLists.txt
│   └── SimpleLatencyTest*.idl    # IDL definitions for each payload (16B–8192B)
└── unified-subscriber/
    ├── LatencySubscriber.c       # Micro-XRCE-DDS Client (macro-based unified code)
    ├── CMakeLists.txt
    └── SimpleLatencyTest*.idl    # IDL definitions for each payload (16B–8192B)
```

---

## Build

### Publisher

```bash
cd unified-publisher
fastddsgen SimpleLatencyTest64.idl   # Generate C++ code from IDL
mkdir build && cd build
cmake -DPAYLOAD_SIZE=64 ..
make
```

### Subscriber

```bash
cd unified-subscriber
fastddsgen -typeros2 SimpleLatencyTest64.idl   # Generate C code from IDL
mkdir build && cd build
cmake -DPAYLOAD_SIZE=64 ..   # Specify payload size (or omit to build all sizes)
make
```

**Generated executables**
- Single size: `LatencySubscriber64`
- All sizes (default): `LatencySubscriber16`, `LatencySubscriber32`, …, `LatencySubscriber8192`

---

## Usage

1. **Start XRCE Agent (Node 1)**  
   ```bash
   MicroXRCEAgent udp4 -p <port_num>
   ```

2. **Run Subscriber (Node 2)**  
   ```bash
   ./LatencySubscriber64 <agent_ip> <port_num> [topic_seed]
   # Example:
   ./LatencySubscriber64 192.168.1.9 2018 80
   ```

3. **Run Publisher (Node 1)**  
   ```bash
   ./LatencyPublisher64 <samples> <subscribers> <csv_path>
   # Example:
   ./LatencyPublisher64 10000 1 result.csv
   ```

---

## Output

- **Terminal:** Real-time statistics (Mean, Median, Min, Max)  
- **CSV file:** `sequence_number, payload_size, latency_microseconds`

---

## Supported Payload Sizes

| Size       | IDL File                  |
|------------|---------------------------|
| 16 bytes   | SimpleLatencyTest16.idl   |
| 32 bytes   | SimpleLatencyTest32.idl   |
| 64 bytes   | SimpleLatencyTest64.idl   |
| 128 bytes  | SimpleLatencyTest128.idl  |
| 256 bytes  | SimpleLatencyTest256.idl  |
| 512 bytes  | SimpleLatencyTest512.idl  |
| 1024 bytes | SimpleLatencyTest1024.idl |
| 2048 bytes | SimpleLatencyTest2048.idl |
| 4096 bytes | SimpleLatencyTest4096.idl |
| 8192 bytes | SimpleLatencyTest8192.idl |
