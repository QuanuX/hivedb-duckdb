// Copyright (c) 2026 QuanuX
// SPDX-License-Identifier: AGPL-3.0-only
#include <duckdb.h>
#include <hivedb/duckdb.hpp>

namespace hivedb::pipeline {
namespace {
void ok(duckdb_state state, const char *detail = "DuckDB appender failed") {
  if (state != DuckDBSuccess)
    throw Error(Errc::io, detail);
}
struct Query {
  duckdb_result data{};
  ~Query() { duckdb_destroy_result(&data); }
};
class Duck final : public Sink {
  duckdb_database db{};
  duckdb_connection conn{};
  duckdb_appender app{};

public:
  void open(const std::filesystem::path &file) {
    if (file.empty() || file.native().find('\0') != std::string::npos)
      throw Error(Errc::invalid_input, "expected DuckDB file");
    ok(duckdb_open(file.c_str(), &db), "cannot open DuckDB database");
    ok(duckdb_connect(db, &conn), "cannot connect to DuckDB");
    // A successful COMMIT to an in-memory database would lose both the
    // projection and the checkpoint when this connection closes. Check the
    // resolved backing store rather than guessing from a filename prefix.
    const auto backing =
        sql("SELECT path FROM duckdb_databases() WHERE NOT internal "
            "AND database_name=current_database() AND type='duckdb' "
            "AND length(path)>0");
    std::error_code ec;
    if (backing.size() != 1 || backing.front().size() != 1 ||
        !std::filesystem::is_regular_file(backing.front()[0], ec) ||
        !std::filesystem::equivalent(file, backing.front()[0], ec))
      throw Error(Errc::invalid_input,
                  "expected a persistent local DuckDB database file");
  }
  ~Duck() override {
    if (app)
      duckdb_appender_destroy(&app);
    if (conn)
      duckdb_disconnect(&conn);
    if (db)
      duckdb_close(&db);
  }
  Engine engine() const noexcept override { return Engine::duckdb; }
  Results sql(const std::string &statement) override {
    Query q;
    if (duckdb_query(conn, statement.c_str(), &q.data) != DuckDBSuccess) {
      const char *error = duckdb_result_error(&q.data);
      throw Error(Errc::io, error ? error : "DuckDB query failed");
    }
    Results rows;
    for (idx_t i = 0; i < duckdb_row_count(&q.data); ++i) {
      auto &row = rows.emplace_back();
      for (idx_t j = 0; j < duckdb_column_count(&q.data); ++j) {
        std::unique_ptr<char, decltype(&duckdb_free)> v(
            duckdb_value_varchar(&q.data, j, i), duckdb_free);
        if (!v)
          throw Error(Errc::conflict, "unexpected null checkpoint");
        row.emplace_back(v.get());
      }
    }
    return rows;
  }
  void begin_rows() override {
    ok(duckdb_appender_create_ext(conn, "temp", "main", "hive_pipe_stage",
                                  &app),
       "cannot open DuckDB staging table");
  }
  void stage(std::span<const Event> batch) override {
    for (const auto &r : batch) {
      ok(duckdb_append_int64(app, static_cast<std::int64_t>(r.seq)));
      ok(duckdb_append_int64(app, r.ingress));
      ok(r.exchange ? duckdb_append_int64(app, *r.exchange)
                    : duckdb_append_null(app));
      ok(duckdb_append_int16(app, r.kind));
      ok(r.value ? duckdb_append_int64(app, *r.value)
                 : duckdb_append_null(app));
      ok(r.kind ? duckdb_append_blob(app, r.payload.data(), r.payload.size())
                : duckdb_append_null(app));
      ok(duckdb_appender_end_row(app));
    }
  }
  void end_rows() override {
    ok(duckdb_appender_close(app));
    ok(duckdb_appender_destroy(&app));
  }
  void abort() noexcept override {
    if (app)
      duckdb_appender_destroy(&app);
    Query q;
    (void)duckdb_query(conn, "ROLLBACK", &q.data);
  }
};
} // namespace
std::unique_ptr<Sink> duckdb(const std::filesystem::path &file) {
  auto db = std::make_unique<Duck>();
  db->open(file);
  return db;
}
} // namespace hivedb::pipeline
