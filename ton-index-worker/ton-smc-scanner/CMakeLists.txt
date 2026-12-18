cmake_minimum_required(VERSION 3.16)

add_library(scanner-core STATIC src/PostgreSQLInserter.cpp src/ShardBatchScanner.cpp src/Snapshot.cpp)
target_include_directories(scanner-core PUBLIC src)
target_compile_features(scanner-core PUBLIC cxx_std_20)
target_link_libraries(scanner-core PUBLIC state-rows pg-connection-actor)

add_executable(ton-smc-scanner src/main.cpp src/SmcScanner.cpp)
target_link_libraries(ton-smc-scanner scanner-core)

set(INTERFACES_DETECTOR_TYPES "" CACHE STRING "Semicolon-separated list of detectors to instantiate")
string(REPLACE ";" "," DETECTORS_COMMA "${INTERFACES_DETECTOR_TYPES}")

if(DETECTORS_COMMA)
    target_compile_definitions(scanner-core PUBLIC INTERFACES_DETECTOR_TYPES=${DETECTORS_COMMA})
endif(DETECTORS_COMMA)

install(TARGETS ton-smc-scanner RUNTIME DESTINATION bin)

add_executable(test-scanner-snapshot EXCLUDE_FROM_ALL test/SnapshotTest.cpp test/FullScanTest.cpp)
target_include_directories(test-scanner-snapshot PRIVATE src)
target_link_libraries(test-scanner-snapshot PRIVATE scanner-core)
add_dependencies(test-scanner-snapshot ton-smc-scanner ton-index-postgres-migrate)
find_package(Python3 COMPONENTS Interpreter QUIET)
if (Python3_Interpreter_FOUND AND GRAMSTAT_INITDB AND GRAMSTAT_PG_CTL)
    enable_testing()
    add_test(NAME scanner_snapshot COMMAND ${Python3_EXECUTABLE}
        ${CMAKE_CURRENT_SOURCE_DIR}/test/snapshot.py
        $<TARGET_FILE:test-scanner-snapshot> $<TARGET_FILE:ton-smc-scanner>
        $<TARGET_FILE:ton-index-postgres-migrate> ${GRAMSTAT_INITDB} ${GRAMSTAT_PG_CTL})
    set_tests_properties(scanner_snapshot PROPERTIES SKIP_RETURN_CODE 77 TIMEOUT 120)
endif()
