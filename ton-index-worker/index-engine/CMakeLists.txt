cmake_minimum_required(VERSION 3.16)

add_library(index-engine-core
        src/IndexScheduler.cpp
        src/TracePayloadBuffer.cpp
        src/ClassifyWorker.cpp
        src/ReplayRun.cpp
        src/TaskPlanning.cpp
        src/BlockInterfacesDetector.cpp
        src/AccountDeltas.cpp
        src/Deployments.cpp
        src/AccountStateHistory.cpp
)
target_include_directories(index-engine-core
        PUBLIC src/
)
target_compile_features(index-engine-core PRIVATE cxx_std_20)
target_link_libraries(index-engine-core
        tondb-scanner
        ton-observability
        mch-classify
        mch-classification-runtime)

add_executable(test-index-stage-retry EXCLUDE_FROM_ALL test/stage-retry.cpp)
target_link_libraries(test-index-stage-retry PRIVATE index-engine-core)
target_include_directories(test-index-stage-retry PRIVATE ../tondb-scanner/test)
target_compile_features(test-index-stage-retry PRIVATE cxx_std_20)
add_test(NAME gramstat_index_stage_retry COMMAND test-index-stage-retry)
set_tests_properties(gramstat_index_stage_retry PROPERTIES TIMEOUT 30)
