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

COPY main.cpp /app/main.cpp

COPY handler.h /app/handler.h
COPY handler.cpp /app/handler.cpp

COPY BrachaHandler.h /app/BrachaHandler.h
COPY BrachaHandler.cpp /app/BrachaHandler.cpp

COPY StreamlinedBrachaHandler.h /app/StreamlinedBrachaHandler.h
COPY StreamlinedBrachaHandler.cpp /app/StreamlinedBrachaHandler.cpp

COPY OptimisticBRBNaive.h /app/OptimisticBRBNaive.h
COPY OptimisticBRBNaive.cpp /app/OptimisticBRBNaive.cpp

COPY OptimisticBRB.h /app/OptimisticBRB.h
COPY OptimisticBRB.cpp /app/OptimisticBRB.cpp

COPY message.h /app/message.h

RUN g++ -std=c++17 main.cpp OptimisticBRB.cpp OptimisticBRBNaive.cpp StreamlinedBrachaHandler.cpp BrachaHandler.cpp handler.cpp -o main \
    -I/usr/local/include \
    -L/usr/local/lib \
    -lsalticidae -luv -lssl -lcrypto

CMD ["./main"]