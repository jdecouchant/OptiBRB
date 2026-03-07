FROM ubuntu:22.04

RUN apt-get update && apt-get install -y \
    build-essential \
    cmake \
    git \
    libuv1-dev \
    libssl-dev \
    pkg-config

WORKDIR /app

# -DSALTICIDAE_NORMAL_LOG=OFF

RUN git clone https://github.com/Determinant/salticidae.git && \
    cd salticidae && \
    cmake -DSALTICIDAE_NORMAL_LOG=OFF . && \
    make && \
    make install

COPY src/ /app/src/

RUN g++ -std=c++17 \
    src/main.cpp \
    src/protocols/OptimisticBRB.cpp \
    src/protocols/OptimisticBRBNaive.cpp \
    src/protocols/StreamlinedBrachaHandler.cpp \
    src/protocols/BrachaHandler.cpp \
    src/handler.cpp \
    -o main \
    -I/usr/local/include \
    -L/usr/local/lib \
    -lsalticidae -luv -lssl -lcrypto

CMD ["./main"]
