cmake_minimum_required(VERSION 3.16)
project(brb_protocols LANGUAGES CXX)

set(CMAKE_CXX_STANDARD 17)
set(CMAKE_CXX_STANDARD_REQUIRED ON)

# Paths to pre-built dependencies.
# Defaults match the Docker build environment (/app/*, /usr/local).
# Override at configure time for native builds, e.g.:
#   cmake -DSALTICIDAE_PREFIX=$HOME/deps -DLIBHOTSTUFF_DIR=$HOME/thesis/libhotstuff ...
set(SALTICIDAE_PREFIX "/usr/local"      CACHE PATH "salticidae install prefix")
set(LIBHOTSTUFF_DIR  "/app/libhotstuff" CACHE PATH "libhotstuff build directory")
set(LIBUV_PREFIX     ""                 CACHE PATH "libuv install prefix (empty = use system)")

add_subdirectory(quill)

add_executable(main
    src/client.cpp
    src/main.cpp
    src/handler.cpp
    src/protocols/BonomiHandler.cpp
    src/protocols/BrachaHandler.cpp
    src/protocols/OptiBRB.cpp
)

target_include_directories(main PRIVATE
    ${SALTICIDAE_PREFIX}/include
    ${LIBHOTSTUFF_DIR}/include
    ${LIBHOTSTUFF_DIR}/secp256k1/include
    /usr/include
)

target_link_directories(main PRIVATE
    ${SALTICIDAE_PREFIX}/lib
    ${LIBHOTSTUFF_DIR}
    ${LIBHOTSTUFF_DIR}/secp256k1/.libs
)

if(LIBUV_PREFIX)
    target_include_directories(main PRIVATE ${LIBUV_PREFIX}/include)
    target_link_directories(main PRIVATE ${LIBUV_PREFIX}/lib)
endif()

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
