#pragma once

#include <pqxx/pqxx>

#include <algorithm>
#include <memory>
#include <stdexcept>
#include <string>
#include <string_view>
#include <tuple>
#include <type_traits>
#include <vector>

// Immutable after preparation. A retry only copies shared pointers to COPY data.
struct PreparedCopyBatch {
  using Chunks = std::vector<std::string>;
  struct Command {
    std::string sql;
    std::shared_ptr<const Chunks> chunks;
  };
  std::vector<Command> commands;
  bool session_staging = false;

  // SQL fragments come from static writer code.
  // Values always travel as COPY data, including those used for upserts.
  void append(const std::string& table, const std::string& columns, const std::string& conflict,
              std::shared_ptr<const Chunks> chunks, const std::string& order_by = {}) {
    if (!chunks) return;
    if (conflict.empty()) {
      commands.push_back({"COPY " + table + " (" + columns + ") FROM STDIN", std::move(chunks)});
      return;
    }

    // COPY has no ON CONFLICT. Keep one typed staging table per target on
    // the leased connection. COMMIT clears it, ROLLBACK undoes the COPY.
    auto stage = "stage_" + table;
    std::replace(stage.begin(), stage.end(), '.', '_');
    if (!session_staging) {
      commands.push_back({"CREATE TEMP TABLE IF NOT EXISTS " + stage +
                          " ON COMMIT DELETE ROWS AS SELECT " + columns + " FROM " + table + " WITH NO DATA", {}});
    }
    // Session staging tables can contain extra columns, e.g. generated pagination IDs.
    auto projection = session_staging ? columns : "*";
    auto fields = session_staging ? " (" + columns + ")" : "";
    commands.push_back({"COPY pg_temp." + stage + fields + " FROM STDIN", std::move(chunks)});
    auto select = "SELECT " + projection + " FROM pg_temp." + stage + " WHERE true";
    if (!order_by.empty()) select += " ORDER BY " + order_by;
    commands.push_back({"INSERT INTO " + table + " (" + columns + ") " + select + conflict, {}});
  }
};

// Row producers can use the existing synchronous sink or format the same
// columns and conflict clauses on a CPU actor without opening a connection.
class PostgresTableTarget {
 public:
  PostgresTableTarget(pqxx::work& txn) : txn_(&txn) {}
  PostgresTableTarget(PreparedCopyBatch& batch) : batch_(&batch) {}

  pqxx::work& transaction() const {
    if (!txn_) throw std::logic_error("No transaction during PostgreSQL row preparation");
    return *txn_;
  }
  PreparedCopyBatch* batch() const { return batch_; }

 private:
  pqxx::work* txn_ = nullptr;
  PreparedCopyBatch* batch_ = nullptr;
};

class CopyTextRows {
 public:
  template <typename... Fields>
  void write(const std::tuple<Fields...>& row) {
    if (!chunks_) chunks_ = std::make_shared<PreparedCopyBatch::Chunks>();
    if (chunks_->empty() || chunks_->back().size() >= 65536) {
      chunks_->emplace_back().reserve(65536);
    }
    auto& out = chunks_->back();
    std::apply([&](const auto&... values) { (write_field(out, values), ...); }, row);
    out.back() = '\n';
  }

  // Join CPU-prepared COPY buffers without reformatting or copying payloads.
  void append(CopyTextRows part) {
    if (!part.chunks_) return;
    if (!chunks_) {
      chunks_ = std::move(part.chunks_);
      return;
    }
    for (auto& chunk : *part.chunks_) chunks_->push_back(std::move(chunk));
  }

  std::shared_ptr<const PreparedCopyBatch::Chunks> take() { return std::move(chunks_); }

 private:
  std::shared_ptr<PreparedCopyBatch::Chunks> chunks_;

  static void escape(std::string& out, std::string_view value) {
    if (value.find('\0') != std::string_view::npos) {
      throw std::invalid_argument("NUL in PostgreSQL text COPY field");
    }
    while (!value.empty()) {
      auto pos = value.find_first_of("\\\t\n\r");
      out.append(value.substr(0, pos));
      if (pos == std::string_view::npos) break;
      switch (value[pos]) {
        case '\\': out += "\\\\"; break;
        case '\t': out += "\\t"; break;
        case '\n': out += "\\n"; break;
        case '\r': out += "\\r"; break;
      }
      value.remove_prefix(pos + 1);
    }
  }

  template <typename T>
  static void write_field(std::string& out, const T& value) {
    if (pqxx::is_null(value)) {
      out += "\\N";
    } else if constexpr (std::is_convertible_v<const T&, std::string_view>) {
      escape(out, value);
    } else {
      // Reuse the pqxx string_traits for hashes, raw addresses, arrays and RefInt256.
      escape(out, pqxx::to_string(value));
    }
    out += '\t';
  }
};
