project(MooncakeStore VERSION 2.0.0)

set(MOONCAKE_STORE_INCLUDE_ROOT "${CMAKE_CURRENT_SOURCE_DIR}/include")

# Extract version components for C++ usage
set(MOONCAKE_STORE_VERSION ${PROJECT_VERSION})

# Read the shared dynamic-package base version from mooncake-wheel/pyproject.toml
set(PYPROJECT_TOML_PATH "${CMAKE_CURRENT_SOURCE_DIR}/../mooncake-wheel/pyproject.toml")
if(EXISTS "${PYPROJECT_TOML_PATH}")
    file(READ "${PYPROJECT_TOML_PATH}" PYPROJECT_CONTENT)
    string(REGEX MATCH "base-version = \"([^\"]+)\"" _ "${PYPROJECT_CONTENT}")
    set(MOONCAKE_DISPLAY_VERSION_BASE "${CMAKE_MATCH_1}")
endif()
if(NOT MOONCAKE_DISPLAY_VERSION_BASE)
    message(WARNING "Could not read display version from ${PYPROJECT_TOML_PATH}; falling back to MOONCAKE_STORE_VERSION")
    set(MOONCAKE_DISPLAY_VERSION_BASE "${MOONCAKE_STORE_VERSION}")
endif()

# Get short git commit hash for display
find_package(Git QUIET)
if(GIT_FOUND)
    execute_process(
        COMMAND ${GIT_EXECUTABLE} rev-parse --short HEAD
        WORKING_DIRECTORY ${CMAKE_CURRENT_SOURCE_DIR}
        OUTPUT_VARIABLE GIT_SHORT_HASH
        OUTPUT_STRIP_TRAILING_WHITESPACE
        ERROR_QUIET
    )
endif()
if(NOT GIT_SHORT_HASH)
    set(GIT_SHORT_HASH "unknown")
endif()
set(MOONCAKE_DISPLAY_VERSION "${MOONCAKE_DISPLAY_VERSION_BASE} (git: ${GIT_SHORT_HASH})")

configure_file(include/version.h.in include/version.h @ONLY)

if (STORE_USE_ETCD)
    set(ETCD_WRAPPER_INCLUDE ${CMAKE_CURRENT_BINARY_DIR}/../mooncake-common/etcd/)
    set(ETCD_WRAPPER_LIB ${CMAKE_CURRENT_BINARY_DIR}/../mooncake-common/etcd/libetcd_wrapper.so)
endif()

if (STORE_USE_K8S_LEASE)
    set(K8S_LEASE_WRAPPER_INCLUDE ${CMAKE_CURRENT_BINARY_DIR}/../mooncake-common/k8s-lease/)
    set(K8S_LEASE_WRAPPER_LIB ${CMAKE_CURRENT_BINARY_DIR}/../mooncake-common/k8s-lease/libk8s_lease_wrapper.so)
endif()

# Optional rocksdb-backed metadata cache (PoC). When enabled, rocksdb is built
# from the bundled source submodule at extern/rocksdb (mirroring how 3fs builds
# it: add_subdirectory + ROCKSDB_NAMESPACE=rocksdb_internal + io_uring/compression
# enabled), instead of importing a prebuilt archive from an external checkout.
# This removes the hard dependency on a sibling 3fs directory and its build tree.
option(STORE_USE_ROCKSDB "Enable rocksdb-backed metadata cache" OFF)
if (STORE_USE_ROCKSDB)
    set(MOONCAKE_ROCKSDB_SOURCE_DIR "${CMAKE_CURRENT_SOURCE_DIR}/../extern/rocksdb")
    if (EXISTS "${MOONCAKE_ROCKSDB_SOURCE_DIR}/CMakeLists.txt")
        # Make option() honor the normal variables set below (3fs does the same
        # via CMAKE_POLICY_DEFAULT_CMP0077). Without this, rocksdb's option()
        # calls clear our WITH_*=OFF normal variables and fall back to their ON
        # defaults (WITH_TOOLS, WITH_BENCHMARK_TOOLS, WITH_ALL_TESTS,
        # ROCKSDB_BUILD_SHARED), needlessly building tools/tests/shared lib.
        set(CMAKE_POLICY_DEFAULT_CMP0077 NEW)
        # Build options mirror 3fs/CMakeLists.txt (add_subdirectory(third_party/rocksdb)):
        #   WITH_LZ4 ON / WITH_ZSTD ON / USE_RTTI ON
        #   WITH_TESTS OFF / WITH_BENCHMARK_TOOLS OFF / WITH_TOOLS OFF / WITH_ALL_TESTS OFF
        # plus a few extra OFF switches (core tools / examples / benchmark / shared lib)
        # to keep the build lean -- mooncake only needs the static library.
        set(WITH_LZ4 ON)
        set(WITH_ZSTD ON)
        set(USE_RTTI ON)
        set(WITH_TESTS OFF)
        set(WITH_BENCHMARK_TOOLS OFF)
        set(WITH_TOOLS OFF)
        set(WITH_CORE_TOOLS OFF)
        set(WITH_ALL_TESTS OFF)
        set(WITH_EXAMPLES OFF)
        set(WITH_BENCHMARK OFF)
        set(ROCKSDB_BUILD_SHARED OFF)
        # Don't let rocksdb's own FAIL_ON_WARNINGS add -Werror to its sources:
        # this pinned v7.1 predates newer GCC warnings (e.g. -Wredundant-move)
        # that would fail the build. 3fs avoids this via its compiler/flag set;
        # here we just disable -Werror for the third-party subtree.
        set(FAIL_ON_WARNINGS OFF)

        add_subdirectory("${MOONCAKE_ROCKSDB_SOURCE_DIR}"
                         "${CMAKE_CURRENT_BINARY_DIR}/extern/rocksdb"
                         EXCLUDE_FROM_ALL)

        # 3fs injects ROCKSDB_NAMESPACE=rocksdb_internal globally at the top level.
        # Here it is scoped to the rocksdb target (PUBLIC) so that both the rocksdb
        # sources and every consumer that links it compile with the same namespace,
        # without leaking the define to unrelated store targets.
        target_compile_definitions(rocksdb PUBLIC ROCKSDB_NAMESPACE=rocksdb_internal)
        # rocksdb's CMake doesn't expose its headers via target_include_directories
        # (3fs adds them on each consumer instead). Surface them PUBLIC on the target
        # so consumers like rocksdb_metadata_backing.cpp get them automatically.
        target_include_directories(rocksdb PUBLIC
            $<BUILD_INTERFACE:${MOONCAKE_ROCKSDB_SOURCE_DIR}/include>)

        message(STATUS "rocksdb metadata cache: enabled (source build from extern/rocksdb)")
        set(MOONCAKE_ROCKSDB_TARGET rocksdb)
    else()
        message(WARNING "STORE_USE_ROCKSDB requested but rocksdb source submodule "
                        "not found at ${MOONCAKE_ROCKSDB_SOURCE_DIR}; run "
                        "`git submodule update --init extern/rocksdb`. Metadata cache "
                        "will use NullMetadataBackingStore.")
        set(STORE_USE_ROCKSDB OFF)
    endif()
endif()

if(TARGET Mooncake::liburing)
  message(STATUS "io_uring: Enabled for mooncake_store")
else()
  message(STATUS "io_uring: Disabled (liburing not found)")
endif()

if(STORE_USE_REDIS)
  message(STATUS "Redis HA backend: Enabled")
endif()

if (NOT STORE_USE_ETCD AND NOT STORE_USE_REDIS AND NOT STORE_USE_K8S_LEASE)
    message(STATUS "Store HA backends are disabled")
endif()

# Add subdirectories
add_subdirectory(src)

if (STORE_USE_ETCD)
    add_subdirectory(tools)
endif()

# Test-only private access support, also used by the eviction benchmark. Never
# link this library into the production master service.
if(BUILD_UNIT_TESTS OR BUILD_BENCHMARK)
  add_library(master_service_test_peer STATIC
              tests/master_service/master_service_test_peer.cpp)
  target_include_directories(master_service_test_peer
                             PUBLIC ${CMAKE_CURRENT_SOURCE_DIR}/tests)
  target_link_libraries(master_service_test_peer PUBLIC mooncake_store)
endif()

if (BUILD_UNIT_TESTS)
    add_subdirectory(tests)
endif()

if (BUILD_BENCHMARK)
    add_subdirectory(benchmarks)
endif()
