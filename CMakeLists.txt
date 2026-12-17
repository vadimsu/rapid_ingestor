cmake_minimum_required(VERSION 3.20)
project(rapid_ingestor)
enable_testing()
set(CMAKE_CXX_STANDARD 20)
set(CMAKE_CXX_STANDARD_REQUIRED ON)
set(CMAKE_CXX_EXTENSIONS OFF)
find_package (Seastar REQUIRED)
find_package (Valgrind)
find_package(ZLIB REQUIRED)
#find_package(Protobuf CONFIG REQUIRED)

include(FindPkgConfig)

include_directories(
        seastar/include
	json/include
	nghttp2/lib/includes
	generated
	opentelemetry-proto/gen/cpp
	protobuf/src
)
link_directories(nghttp2/lib/.libs)

set(RAPID_INGESTOR_TRANSFORM_SOURCES
	src/rapid_ingestor_vrl.cc
	src/rapid_ingestor_transforms.cc
)

set(RAPID_INGESTOR_CORE_SOURCES
	${RAPID_INGESTOR_TRANSFORM_SOURCES}
	src/rapid_ingestor_pipeline.cc
	src/rapid_ingestor_listener.cc
	src/rapid_ingestor_forward_protocol.cc
	src/rapid_ingestor_otel.cc
	src/rapid_ingestor_nghttp2_callbacks.cc
	src/rapid_ingestor_clickhouse_sink.cc
	generated/opentelemetry/proto/common/v1/common.pb.cc
	generated/opentelemetry/proto/resource/v1/resource.pb.cc
	generated/opentelemetry/proto/trace/v1/trace.pb.cc
	generated/opentelemetry/proto/metrics/v1/metrics.pb.cc
	generated/opentelemetry/proto/logs/v1/logs.pb.cc
	generated/opentelemetry/proto/collector/logs/v1/logs_service.pb.cc
	generated/opentelemetry/proto/collector/trace/v1/trace_service.pb.cc
	generated/opentelemetry/proto/collector/metrics/v1/metrics_service.pb.cc
)

add_executable(rapid_ingestor
        ${RAPID_INGESTOR_CORE_SOURCES}
        src/rapid_ingestor.cc)

target_link_libraries (
        rapid_ingestor
	PRIVATE libnghttp2.a
	PRIVATE ZLIB::ZLIB
        PRIVATE Seastar::seastar
	PRIVATE protobuf::libprotobuf
	)
        set(CMAKE_CXX_FLAGS "-O3 -DSEASTAR_SSTRING -DSEASTAR_HEAPPROF")
set_target_properties(rapid_ingestor
        PROPERTIES
        RUNTIME_OUTPUT_DIRECTORY "${CMAKE_BINARY_DIR}/bin")

add_executable(pipeline_execution_plan_test
        tests/pipeline_execution_plan_test.cc)
target_include_directories(pipeline_execution_plan_test PRIVATE
        ${CMAKE_CURRENT_SOURCE_DIR})
target_compile_definitions(pipeline_execution_plan_test PRIVATE
        SEASTAR_SSTRING SEASTAR_HEAPPROF
        SEASTAR_SCHEDULING_GROUPS_COUNT=16)
target_link_libraries(pipeline_execution_plan_test PRIVATE Seastar::seastar)
add_test(NAME pipeline_execution_plan_test
        COMMAND pipeline_execution_plan_test)

add_executable(pipeline_router_factory_test
        ${RAPID_INGESTOR_CORE_SOURCES}
        tests/pipeline_router_factory_test.cc)
target_include_directories(pipeline_router_factory_test PRIVATE
        ${CMAKE_CURRENT_SOURCE_DIR}
        ${CMAKE_CURRENT_SOURCE_DIR}/seastar/include
        ${CMAKE_CURRENT_SOURCE_DIR}/json/include
        ${CMAKE_CURRENT_SOURCE_DIR}/nghttp2/lib/includes
        ${CMAKE_CURRENT_SOURCE_DIR}/generated
        ${CMAKE_CURRENT_SOURCE_DIR}/opentelemetry-proto/gen/cpp
        ${CMAKE_CURRENT_SOURCE_DIR}/protobuf/src)
target_link_libraries(pipeline_router_factory_test
        PRIVATE libnghttp2.a
        PRIVATE ZLIB::ZLIB
        PRIVATE Seastar::seastar
        PRIVATE protobuf::libprotobuf)
target_compile_definitions(pipeline_router_factory_test PRIVATE
        SEASTAR_SSTRING SEASTAR_HEAPPROF
        SEASTAR_SCHEDULING_GROUPS_COUNT=16)
add_test(NAME pipeline_router_factory_test
        COMMAND pipeline_router_factory_test)

add_executable(config_pipeline_test
        ${RAPID_INGESTOR_TRANSFORM_SOURCES}
        tests/config_pipeline_test.cc)
target_include_directories(config_pipeline_test PRIVATE
        ${CMAKE_CURRENT_SOURCE_DIR}
        ${CMAKE_CURRENT_SOURCE_DIR}/seastar/include
        ${CMAKE_CURRENT_SOURCE_DIR}/json/include)
target_compile_definitions(config_pipeline_test PRIVATE
        SEASTAR_SSTRING SEASTAR_HEAPPROF
        SEASTAR_SCHEDULING_GROUPS_COUNT=16)
target_link_libraries(config_pipeline_test PRIVATE Seastar::seastar)
add_test(NAME config_pipeline_test
        COMMAND config_pipeline_test)

add_executable(metrics_config_test
        ${RAPID_INGESTOR_TRANSFORM_SOURCES}
        tests/metrics_config_test.cc)
target_include_directories(metrics_config_test PRIVATE
        ${CMAKE_CURRENT_SOURCE_DIR}
        ${CMAKE_CURRENT_SOURCE_DIR}/seastar/include
        ${CMAKE_CURRENT_SOURCE_DIR}/json/include)
target_compile_definitions(metrics_config_test PRIVATE
        SEASTAR_SSTRING SEASTAR_HEAPPROF
        SEASTAR_SCHEDULING_GROUPS_COUNT=16)
target_link_libraries(metrics_config_test PRIVATE Seastar::seastar)
add_test(NAME metrics_config_test
        COMMAND metrics_config_test)

add_executable(record_ownership_test
        tests/record_ownership_test.cc)
target_include_directories(record_ownership_test PRIVATE
        ${CMAKE_CURRENT_SOURCE_DIR}
        ${CMAKE_CURRENT_SOURCE_DIR}/seastar/include)
target_compile_definitions(record_ownership_test PRIVATE
        SEASTAR_SSTRING SEASTAR_HEAPPROF
        SEASTAR_SCHEDULING_GROUPS_COUNT=16)
target_link_libraries(record_ownership_test PRIVATE Seastar::seastar)
add_test(NAME record_ownership_test
        COMMAND record_ownership_test)

add_executable(admission_control_test
        tests/admission_control_test.cc)
target_include_directories(admission_control_test PRIVATE
        ${CMAKE_CURRENT_SOURCE_DIR}
        ${CMAKE_CURRENT_SOURCE_DIR}/seastar/include)
target_compile_definitions(admission_control_test PRIVATE
        SEASTAR_SSTRING SEASTAR_HEAPPROF
        SEASTAR_SCHEDULING_GROUPS_COUNT=16)
target_link_libraries(admission_control_test PRIVATE Seastar::seastar)
add_test(NAME admission_control_test
        COMMAND admission_control_test)

add_executable(message_parser_regression_test
        tests/message_parser_regression_test.cc)
target_include_directories(message_parser_regression_test PRIVATE
        ${CMAKE_CURRENT_SOURCE_DIR}
        ${CMAKE_CURRENT_SOURCE_DIR}/seastar/include)
target_compile_definitions(message_parser_regression_test PRIVATE
        SEASTAR_SSTRING SEASTAR_HEAPPROF
        SEASTAR_SCHEDULING_GROUPS_COUNT=16)
target_link_libraries(message_parser_regression_test PRIVATE
        ZLIB::ZLIB
        Seastar::seastar)
add_test(NAME message_parser_regression_test
        COMMAND message_parser_regression_test)

add_executable(spill_queue_test tests/spill_queue_test.cc)
target_include_directories(spill_queue_test PRIVATE
        ${CMAKE_CURRENT_SOURCE_DIR}
        ${CMAKE_CURRENT_SOURCE_DIR}/seastar/include)
target_compile_definitions(spill_queue_test PRIVATE
        SEASTAR_SSTRING SEASTAR_HEAPPROF
        SEASTAR_SCHEDULING_GROUPS_COUNT=16)
target_link_libraries(spill_queue_test PRIVATE Seastar::seastar)
add_test(NAME spill_queue_test COMMAND spill_queue_test)

add_executable(transforms_test
        ${RAPID_INGESTOR_TRANSFORM_SOURCES}
        tests/transforms_test.cc)
target_include_directories(transforms_test PRIVATE
        ${CMAKE_CURRENT_SOURCE_DIR}
        ${CMAKE_CURRENT_SOURCE_DIR}/seastar/include
        ${CMAKE_CURRENT_SOURCE_DIR}/json/include)
target_compile_definitions(transforms_test PRIVATE
        SEASTAR_SSTRING SEASTAR_HEAPPROF
        SEASTAR_SCHEDULING_GROUPS_COUNT=16)
target_link_libraries(transforms_test PRIVATE Seastar::seastar)
add_test(NAME transforms_test COMMAND transforms_test)
