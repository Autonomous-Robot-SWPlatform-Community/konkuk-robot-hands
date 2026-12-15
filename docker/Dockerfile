FROM ros:jazzy-ros-base

RUN apt-get update && apt-get install -y --no-install-recommends \
    python3-colcon-common-extensions \
    python3-rosdep \
    python3-vcstool \
    build-essential cmake git \
    libasio-dev libtinyxml2-dev \
    libssl-dev \
    libyaml-cpp-dev \
    libpcap-dev \
    pkg-config \
    && rm -rf /var/lib/apt/lists/*

RUN rosdep init || true

WORKDIR /ws
CMD ["/bin/bash"]

RUN apt-get update && apt-get install -y --no-install-recommends \
    ros-jazzy-osrf-testing-tools-cpp \
    ros-jazzy-test-msgs \
    && rm -rf /var/lib/apt/lists/*
