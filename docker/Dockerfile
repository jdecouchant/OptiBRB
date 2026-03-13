# Stage 1: Build environment
FROM ubuntu:22.04 AS builder

# Install build dependencies
RUN apt-get update && apt-get install -y \
    build-essential \
    cmake \
    libuv1-dev \
    libssl-dev \
    pkg-config \
    autoconf \
    libtool \
    && rm -rf /var/lib/apt/lists/*

WORKDIR /app

# 1. Build salticidae (using local source for efficiency and consistency)
COPY salticidae/ /app/salticidae/
RUN cd salticidae && \
    cmake -DSALTICIDAE_NORMAL_LOG=OFF . && \
    make -j$(nproc) && \
    make install

# 2. Build libhotstuff (which includes secp256k1)
COPY libhotstuff/ /app/libhotstuff/
RUN cd libhotstuff && \
    cmake -DCMAKE_BUILD_TYPE=Release . && \
    make -j$(nproc)

# 3. Build your main application
COPY src/ /app/src/
RUN g++ -std=c++17 \
    src/main.cpp \
    src/protocols/OptiBRB.cpp \
    src/protocols/StreamlinedBrachaHandler.cpp \
    src/protocols/BrachaHandler.cpp \
    src/handler.cpp \
    -o main \
    -I/usr/local/include \
    -I/app/libhotstuff/include \
    -L/usr/local/lib \
    -L/app/libhotstuff \
    -lsalticidae -lhotstuff -luv -lssl -lcrypto

# Stage 2: Runtime environment
FROM ubuntu:22.04

# Install runtime dependencies only
RUN apt-get update && apt-get install -y \
    libuv1 \
    libssl3 \
    && rm -rf /var/lib/apt/lists/*

WORKDIR /app

# Copy the main binary and hotstuff examples/tools
COPY --from=builder /app/main .
COPY --from=builder /app/libhotstuff/examples/hotstuff-app /usr/local/bin/
COPY --from=builder /app/libhotstuff/examples/hotstuff-client /usr/local/bin/
COPY --from=builder /app/libhotstuff/hotstuff-keygen /usr/local/bin/
COPY --from=builder /app/libhotstuff/hotstuff-tls-keygen /usr/local/bin/

# Ensure the system knows where to find shared libraries if any
RUN ldconfig

CMD ["./main"]
