# QuanuX HiveDB DuckDB connector 0.2.0

This independent C++26 adapter streams verified HiveDB batches into DuckDB through its native appender. Select a local DuckDB database file dedicated to the projection. It preserves tick values, original FIX bytes and native sparse records. The source remains authoritative.

## Install

Use CMake 3.31+, [HiveDBPipeline](https://github.com/QuanuX/hivedb-pipeline) and all its prerequisites. Provide the DuckDB C headers and shared library (qualified with 1.4.3) in your development environment. Use the corresponding library installation on the runtime host.

```sh
cmake -S . -B build -DCMAKE_BUILD_TYPE=Release -DCMAKE_INSTALL_PREFIX="$prefix" \
  "-DCMAKE_PREFIX_PATH=$pipeline;$core;$sdk;$arrow_adapter;$apache_arrow;$database_sdk"
cmake --build build --parallel
cmake --install build
"$prefix/bin/hive-duckdb" "$capture" "$file_id" "$root" "$destination" --verify-prefix
```

Pin the ID and root from the producer's trusted handoff. Use a closed D02 file or the complete record directory. The destination transaction commits the new rows and checkpoint together. A retry with the same pins inserts no duplicates. Check the [transfer contract](https://github.com/QuanuX/hivedb-pipeline#transfer-contract) for schema, byte bounds and restart behavior. Supplied paths and connections are trusted.

The connector checks that DuckDB opened the requested local file before sending rows. Volatile destinations such as `:memory:` fail because a later connection must be able to reconcile the checkpoint.

For an installed C++ consumer use `find_package(HiveDBDuckDB 0.2.0 EXACT CONFIG REQUIRED)` and link `HiveDB::duckdb`.

```cpp
#include <hivedb/duckdb.hpp>

auto project(const std::filesystem::path &source, const hivedb::pipeline::Options &pins, const std::filesystem::path &destination) {
  auto sink = hivedb::pipeline::duckdb(destination);
  return hivedb::pipeline::sync(*sink, source, pins);
}
```

Copyright (c) 2026 QuanuX. AGPL-3.0-only. QuanuX does not accept outside contributions.
