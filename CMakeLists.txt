cmake_minimum_required(VERSION 3.16)
project(brb_protocols LANGUAGES CXX)

set(CMAKE_CXX_STANDARD 17)
set(CMAKE_CXX_STANDARD_REQUIRED ON)

add_subdirectory(quill)

add_executable(main
    src/main.cpp
    src/handler.cpp
    src/protocols/BrachaHandler.cpp
    src/protocols/StreamlinedBrachaHandler.cpp
    src/protocols/OptiBRB.cpp
    src/protocols/OptimisticBRB.cpp
    src/protocols/OptimisticBRBNaive.cpp
)

target_include_directories(main PRIVATE
    /usr/local/include
    /app/libhotstuff/include
    /app/libhotstuff/secp256k1/include
    /usr/include
)

target_link_directories(main PRIVATE
    /usr/local/lib
    /app/libhotstuff
    /app/libhotstuff/secp256k1/.libs
    /usr/lib/aarch64-linux-gnu
)

target_link_libraries(main PRIVATE
    salticidae
    hotstuff
    secp256k1
    uv
    ssl
    crypto
    quill::quill
)

target_compile_definitions(main PRIVATE
    QUILL_COMPILE_ACTIVE_LOG_LEVEL=QUILL_COMPILE_ACTIVE_LOG_LEVEL_INFO
)
