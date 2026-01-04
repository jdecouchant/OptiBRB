cc_library(
    name = "salticidae_lib",
    srcs = glob(["src/*.cpp"]),
    hdrs = glob(["include/salticidae/*.h", "src/*.h"]),
    includes = ["include"],
    defines = ["SALTICIDAE_NORMAL_LOG=OFF"],
    visibility = ["//visibility:public"],
    # These link to the libraries installed via apt-get in your Dockerfile
    linkopts = [
        "-luv",
        "-lssl",
        "-lcrypto",
    ],
)