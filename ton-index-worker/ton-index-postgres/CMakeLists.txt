cmake_minimum_required(VERSION 3.16)

find_package(PostgreSQL REQUIRED)
add_library(pg-connection-actor STATIC src/PgConnectionActor.cpp)
target_compile_features(pg-connection-actor PUBLIC cxx_std_20)
target_include_directories(pg-connection-actor PUBLIC src)
target_link_libraries(pg-connection-actor PUBLIC tdactor tdutils PostgreSQL::PostgreSQL)

add_library(state-rows STATIC src/StateRows.cpp)
target_include_directories(state-rows PUBLIC src)
target_link_libraries(state-rows PUBLIC tondb-scanner pqxx)

add_library(state-writer STATIC src/StateWriter.cpp src/StateDelta.cpp)
target_link_libraries(state-writer PUBLIC state-rows pg-connection-actor index-engine-core)

add_executable(test-state-writer EXCLUDE_FROM_ALL test/StateWriterTest.cpp)
target_include_directories(test-state-writer PRIVATE ../tondb-scanner/test)
target_link_libraries(test-state-writer PRIVATE state-writer)
add_dependencies(test-state-writer ton-index-postgres-migrate)

add_executable(test-pg-connection-actor test/PgConnectionActorTest.cpp)
target_link_libraries(test-pg-connection-actor PRIVATE pg-connection-actor)
if (CMAKE_SYSTEM_NAME STREQUAL "Linux")
    # Count notifications released by the actor without depending on allocator/RSS behavior.
    target_link_options(test-pg-connection-actor PRIVATE "LINKER:--wrap=PQfreemem")
endif()

add_library(archive-history STATIC
    src/HistoryWriter.cpp
    src/LeaderLease.cpp
    src/ProgressTracker.cpp
    src/PartitionMaintenance.cpp
    src/PartitionManagerPostgres.cpp
    src/ActionCopy.cpp
    src/ClassifierWriter.cpp
    src/HistoryRows.cpp
    src/GramstatPostgres.cpp
    src/TokenStatesPostgres.cpp
    src/ValidatorRoundResultsPostgres.cpp
)
target_include_directories(archive-history PUBLIC src PRIVATE ${CMAKE_CURRENT_BINARY_DIR})
target_link_libraries(archive-history PUBLIC tondb-scanner pqxx pg-connection-actor mch-classify)

add_executable(test-archive-history EXCLUDE_FROM_ALL test/ArchiveHistoryTest.cpp)
target_link_libraries(test-archive-history PRIVATE archive-history)

add_library(live-writer STATIC
    src/FailoverWatchdog.cpp
    src/InsertManagerPostgres.cpp
    src/StateStartup.cpp
)
target_link_libraries(live-writer PUBLIC archive-history state-writer)

add_executable(test-live-state EXCLUDE_FROM_ALL test/LiveStateTest.cpp)
target_link_libraries(test-live-state PRIVATE live-writer)
add_dependencies(test-live-state ton-index-postgres-migrate test-archive-history)

add_library(reclassify-core STATIC
    src/ClassificationTaskRunner.cpp
    src/ReclassifyInput.cpp
    src/ReclassifyPostgres.cpp
    src/ReclassifyWriter.cpp
)
target_link_libraries(reclassify-core PUBLIC archive-history index-engine-core)

add_executable(ton-index-postgres src/main.cpp)
target_link_libraries(ton-index-postgres PRIVATE live-writer reclassify-core)
target_link_options(ton-index-postgres PUBLIC -rdynamic)

install(TARGETS ton-index-postgres RUNTIME DESTINATION bin)

# Only the benchmark binary compiles the fixed-height source and timing probes.
add_executable(bench-live-latency EXCLUDE_FROM_ALL
    src/main.cpp ../index-engine/src/IndexScheduler.cpp
    src/StateWriter.cpp src/HistoryWriter.cpp src/ProgressTracker.cpp)
target_compile_definitions(bench-live-latency PRIVATE TON_BENCH_LIVE_LATENCY)
target_include_directories(bench-live-latency PRIVATE test)
target_link_libraries(bench-live-latency PRIVATE live-writer reclassify-core)
target_link_options(bench-live-latency PRIVATE -rdynamic)
add_dependencies(bench-live-latency ton-index-postgres-migrate)

# Embed readable SQL in the binary, including for standalone deployment.
foreach(name common state history cold hot token_states validator_round_results gramstat
             state_indexes history_indexes gramstat_indexes)
    set(path "${CMAKE_CURRENT_SOURCE_DIR}/src/schema/${name}.sql")
    set_property(DIRECTORY APPEND PROPERTY CMAKE_CONFIGURE_DEPENDS "${path}")
    file(READ "${path}" SQL_${name})
endforeach()
configure_file(src/Schema.h.in Schema.h @ONLY)

add_executable(ton-index-postgres-migrate
    src/migrate.cpp
)

target_include_directories(ton-index-postgres-migrate PRIVATE ${CMAKE_CURRENT_BINARY_DIR})
target_compile_features(ton-index-postgres-migrate PRIVATE cxx_std_20)
target_link_libraries(ton-index-postgres-migrate pqxx tdutils)
target_link_options(ton-index-postgres-migrate PUBLIC -rdynamic)

install(TARGETS ton-index-postgres-migrate RUNTIME DESTINATION bin)

add_executable(classifier-failure-test
    test/ClassifierFailureTest.cpp
)
target_include_directories(classifier-failure-test PRIVATE src)
target_compile_features(classifier-failure-test PRIVATE cxx_std_20)
target_link_libraries(classifier-failure-test PRIVATE pqxx tdutils)

enable_testing()
add_test(NAME classifier_failure COMMAND classifier-failure-test)

add_executable(test-pgton EXCLUDE_FROM_ALL test/pgton.cpp)
target_link_libraries(test-pgton PRIVATE tondb-scanner pqxx)
add_test(NAME pgton_writer COMMAND test-pgton
    ${CMAKE_CURRENT_SOURCE_DIR}/../../ton-index-go/index/models/testdata/pgton.txt)

add_executable(test-gramstat-postgres EXCLUDE_FROM_ALL test/total_supply.cpp src/GramstatPostgres.cpp src/TokenStatesPostgres.cpp src/ValidatorRoundResultsPostgres.cpp src/PartitionManagerPostgres.cpp)
target_include_directories(test-gramstat-postgres PRIVATE src ${CMAKE_CURRENT_BINARY_DIR})
target_link_libraries(test-gramstat-postgres PRIVATE tondb-scanner pqxx)
add_dependencies(test-gramstat-postgres ton-index-postgres-migrate)
add_dependencies(test-archive-history ton-index-postgres-migrate)

find_package(Python3 COMPONENTS Interpreter QUIET)
find_program(GRAMSTAT_PG_CONFIG pg_config)
if (GRAMSTAT_PG_CONFIG)
    execute_process(COMMAND ${GRAMSTAT_PG_CONFIG} --bindir
        OUTPUT_VARIABLE GRAMSTAT_PG_BINDIR OUTPUT_STRIP_TRAILING_WHITESPACE)
endif()
find_program(GRAMSTAT_INITDB initdb HINTS ${GRAMSTAT_PG_BINDIR})
find_program(GRAMSTAT_PG_CTL pg_ctl HINTS ${GRAMSTAT_PG_BINDIR})
if (Python3_Interpreter_FOUND AND GRAMSTAT_INITDB AND GRAMSTAT_PG_CTL)
    add_test(NAME gramstat_postgres COMMAND ${Python3_EXECUTABLE}
        ${CMAKE_CURRENT_SOURCE_DIR}/test/total_supply_pg.py
        $<TARGET_FILE:test-gramstat-postgres> ${GRAMSTAT_INITDB} ${GRAMSTAT_PG_CTL}
        $<TARGET_FILE:ton-index-postgres-migrate>)
    add_test(NAME pg_connection_actor COMMAND ${Python3_EXECUTABLE}
        ${CMAKE_CURRENT_SOURCE_DIR}/test/pg_connection_actor.py
        $<TARGET_FILE:test-pg-connection-actor> ${GRAMSTAT_INITDB} ${GRAMSTAT_PG_CTL})
    add_test(NAME archive_history COMMAND ${Python3_EXECUTABLE}
        ${CMAKE_CURRENT_SOURCE_DIR}/test/archive_history.py
        $<TARGET_FILE:test-archive-history> ${GRAMSTAT_INITDB} ${GRAMSTAT_PG_CTL}
        $<TARGET_FILE:ton-index-postgres-migrate>)
    add_test(NAME state_writer COMMAND ${Python3_EXECUTABLE}
        ${CMAKE_CURRENT_SOURCE_DIR}/test/state_writer.py
        $<TARGET_FILE:test-state-writer> ${GRAMSTAT_INITDB} ${GRAMSTAT_PG_CTL}
        $<TARGET_FILE:ton-index-postgres-migrate>)
    set_tests_properties(state_writer PROPERTIES SKIP_RETURN_CODE 77 TIMEOUT 120)
    add_test(NAME live_state COMMAND ${Python3_EXECUTABLE}
        ${CMAKE_CURRENT_SOURCE_DIR}/test/live_state.py
        $<TARGET_FILE:test-live-state> ${GRAMSTAT_INITDB} ${GRAMSTAT_PG_CTL}
        $<TARGET_FILE:ton-index-postgres-migrate>)
    set_tests_properties(live_state PROPERTIES SKIP_RETURN_CODE 77 TIMEOUT 150)
    add_test(NAME leader_handoff COMMAND ${Python3_EXECUTABLE}
        ${CMAKE_CURRENT_SOURCE_DIR}/test/leader_handoff.py
        $<TARGET_FILE:test-live-state> ${GRAMSTAT_INITDB} ${GRAMSTAT_PG_CTL}
        $<TARGET_FILE:ton-index-postgres-migrate>)
    set_tests_properties(leader_handoff PROPERTIES SKIP_RETURN_CODE 77 TIMEOUT 120)
    add_test(NAME live_history COMMAND ${Python3_EXECUTABLE}
        ${CMAKE_CURRENT_SOURCE_DIR}/test/live_history.py
        $<TARGET_FILE:test-archive-history> ${GRAMSTAT_INITDB} ${GRAMSTAT_PG_CTL}
        $<TARGET_FILE:ton-index-postgres-migrate> $<TARGET_FILE:ton-index-postgres>)
    set_tests_properties(gramstat_postgres pg_connection_actor archive_history live_history PROPERTIES SKIP_RETURN_CODE 77)

    add_executable(test-reclassify EXCLUDE_FROM_ALL test/ReclassifyTest.cpp)
    target_include_directories(test-reclassify PRIVATE src)
    target_link_libraries(test-reclassify PRIVATE reclassify-core)
    add_dependencies(test-reclassify ton-index-postgres-migrate ton-index-postgres)
    add_test(NAME reclassify_postgres COMMAND ${Python3_EXECUTABLE}
        ${CMAKE_CURRENT_SOURCE_DIR}/test/reclassify_pg.py
        $<TARGET_FILE:test-reclassify> $<TARGET_FILE:ton-index-postgres> ${GRAMSTAT_INITDB} ${GRAMSTAT_PG_CTL}
        $<TARGET_FILE:ton-index-postgres-migrate>)
    set_tests_properties(reclassify_postgres PROPERTIES SKIP_RETURN_CODE 77 TIMEOUT 150)
endif()
