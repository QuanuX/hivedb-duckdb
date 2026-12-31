// Copyright (c) 2026 QuanuX
// SPDX-License-Identifier: AGPL-3.0-only
#include <hivedb/duckdb.hpp>
int main(int argc, char **argv) {
  using namespace hivedb::pipeline;
  return cli(argc, argv, Engine::duckdb, duckdb);
}
