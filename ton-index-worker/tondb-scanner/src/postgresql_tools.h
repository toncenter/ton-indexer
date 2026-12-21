#pragma once
#include <pqxx/pqxx>
#include <map>
#include <vector>
#include "IndexData.h"
#include "PostgresBatch.h"

namespace pqxx
{

template<> struct nullness<schema::BlockReference> : pqxx::no_null<schema::BlockReference> {};

template<> struct string_traits<schema::BlockReference>
{
  static constexpr bool converts_to_string{true};
  static constexpr bool converts_from_string{false};

  static zview to_buf(char *begin, char *end, schema::BlockReference const &value) {
    return zview{
      begin,
      static_cast<std::size_t>(into_buf(begin, end, value) - begin - 1)};
  }

  static char *into_buf(char *begin, char *end, schema::BlockReference const &value) {
    std::ostringstream stream;
    stream << "(" << value.workchain << ", " << value.shard << ", " << value.seqno << ")";
    auto text = stream.str();
    if (pqxx::internal::cmp_greater_equal(std::size(text), end - begin))
      throw conversion_overrun{"Not enough buffer for schema::BlockReference."};
    std::memcpy(begin, text.c_str(), std::size(text) + 1);
    return begin + std::size(text) + 1;
  }
  static std::size_t size_buffer(schema::BlockReference const &value) noexcept {
    return 64;
  }
};

template<> struct nullness<td::RefInt256>
{
  static constexpr bool has_null{true};

  static constexpr bool always_null{false};

  static bool is_null(td::RefInt256 const &value) {
    return value.is_null();
  }
};

template<> struct string_traits<td::RefInt256>
{
  static constexpr bool converts_to_string{true};
  static constexpr bool converts_from_string{false};

  static zview to_buf(char *begin, char *end, td::RefInt256 const &value) {
    return zview{begin, static_cast<std::size_t>(into_buf(begin, end, value) - begin - 1)};
  }

  static char *into_buf(char *begin, char *end, td::RefInt256 const &value) {
    auto text = value->to_dec_string();
    if (pqxx::internal::cmp_greater_equal(std::size(text), end - begin))
      throw conversion_overrun{"Not enough buffer for td::RefInt256."};
    std::memcpy(begin, text.c_str(), std::size(text) + 1);
    return begin + std::size(text) + 1;
  }
  static std::size_t size_buffer(td::RefInt256 const &value) noexcept {
    return 128;
  }
};

template<> struct nullness<block::StdAddress> : pqxx::no_null<block::StdAddress> {};

template<> struct string_traits<block::StdAddress>
{
  static constexpr bool converts_to_string{true};
  static constexpr bool converts_from_string{false};

  static zview to_buf(char *begin, char *end, block::StdAddress const &value) {
    return zview{begin, static_cast<std::size_t>(into_buf(begin, end, value) - begin - 1)};
  }

  static char *into_buf(char *begin, char *end, block::StdAddress const &value) {
    std::ostringstream stream;
    stream << value.workchain << ":" << value.addr;
    auto text = stream.str();
    if (pqxx::internal::cmp_greater_equal(std::size(text), end - begin))
      throw conversion_overrun{"Not enough buffer for block::StdAddress."};
    std::memcpy(begin, text.c_str(), std::size(text) + 1);
    return begin + std::size(text) + 1;
  }
  static std::size_t size_buffer(block::StdAddress const &value) noexcept {
    return 80;
  }
};

template<> struct nullness<td::Bits256> : pqxx::no_null<td::Bits256> {};

template<> struct string_traits<td::Bits256>
{
  static constexpr bool converts_to_string{true};
  static constexpr bool converts_from_string{false};

  static zview to_buf(char *begin, char *end, td::Bits256 const &value) {
    return zview{begin, static_cast<std::size_t>(into_buf(begin, end, value) - begin - 1)};
  }

  static char *into_buf(char *begin, char *end, td::Bits256 const &value) {
    auto text = td::base64_encode(value.as_slice());
    if (pqxx::internal::cmp_greater_equal(std::size(text), end - begin))
      throw conversion_overrun{"Not enough buffer for td::Bits256."};
    std::memcpy(begin, text.c_str(), std::size(text) + 1);
    return begin + std::size(text) + 1;
  }
  static std::size_t size_buffer(td::Bits256 const &value) noexcept {
    return 64;
  }
};

template<> struct nullness<vm::CellHash> : pqxx::no_null<vm::CellHash> {};

template<> struct string_traits<vm::CellHash>
{
  static constexpr bool converts_to_string{true};
  static constexpr bool converts_from_string{false};

  static zview to_buf(char *begin, char *end, vm::CellHash const &value) {
    return zview{begin, static_cast<std::size_t>(into_buf(begin, end, value) - begin - 1)};
  }

  static char *into_buf(char *begin, char *end, vm::CellHash const &value) {
    auto text = td::base64_encode(value.as_slice());
    if (pqxx::internal::cmp_greater_equal(std::size(text), end - begin))
      throw conversion_overrun{"Not enough buffer for vm::CellHash."};
    std::memcpy(begin, text.c_str(), std::size(text) + 1);
    return begin + std::size(text) + 1;
  }
  static std::size_t size_buffer(vm::CellHash const &value) noexcept {
    return 64;
  }
};
}

class PopulateTableStream {
private:
    PostgresTableTarget target_;
    CopyTextRows rows_;
    std::string table_name_;
    std::vector<std::string_view> column_names_;
    int batch_size_;
    bool with_copy_;
    bool is_first_row_{true};
    std::optional<pqxx::stream_to> copy_stream_;
    std::ostringstream insert_stream_;
    std::string conflict_clause_;

    bool conflict_clause_added_{false};

    enum class ConflictAction { None, DoNothing, DoUpdate };
    ConflictAction conflict_action_{ConflictAction::None};
    std::string conflict_target_;
    std::string update_condition_;
    // Columns included in the DO UPDATE SET clause. By default all inserted columns are
    // updated for backwards compatibility; callers can provide only mutable columns to
    // avoid needlessly marking conflict keys as updated.
    std::vector<std::string> update_columns_;
    // Optional per-column update expressions overriding the default `col = EXCLUDED.col`
    // in the ON CONFLICT DO UPDATE clause (e.g. `col = GREATEST(table.col, EXCLUDED.col)`).
    std::map<std::string, std::string> column_overrides_;

public:
    struct UpsertConfig {
        std::initializer_list<std::string_view> conflict_columns;
        std::string_view update_condition;
    };

    PopulateTableStream(
        PostgresTableTarget target,
        std::string_view table_name,
        std::initializer_list<std::string_view> column_names,
        int batch_size,
        bool with_copy = false)
        : target_(target)
        , table_name_(table_name)
        , column_names_(column_names)
        , batch_size_(batch_size)
        , with_copy_(with_copy)
    {
        if (!target_.batch()) initializeStream();
    }

    void setConflictDoNothing() {
        if (with_copy_) {
            throw std::runtime_error("ON CONFLICT not supported with COPY mode");
        }
        conflict_action_ = ConflictAction::DoNothing;
        buildConflictClause();
    }

    void setConflictDoUpdate(std::initializer_list<std::string_view> conflict_columns, std::string_view update_condition,
                             std::map<std::string_view, std::string_view> column_overrides = {}) {
        setConflictUpdateTarget("(" + pqxx::separated_list(", ", conflict_columns) + ")",
                                column_names_, update_condition, std::move(column_overrides));
    }

    void setConflictDoUpdate(std::initializer_list<std::string_view> conflict_columns,
                             std::initializer_list<std::string_view> update_columns,
                             std::string_view update_condition,
                             std::map<std::string_view, std::string_view> column_overrides = {}) {
        setConflictUpdateTarget("(" + pqxx::separated_list(", ", conflict_columns) + ")",
                                update_columns, update_condition, std::move(column_overrides));
    }

    void setConflictDoUpdateOnConstraint(std::string_view constraint,
                                         std::initializer_list<std::string_view> update_columns,
                                         std::string_view update_condition) {
        const auto name = target_.batch() ? std::string(constraint) : target_.transaction().quote_name(constraint);
        setConflictUpdateTarget("ON CONSTRAINT " + name, update_columns, update_condition, {});
    }

private:
    template <class Columns>
    void setConflictUpdateTarget(std::string conflict_target, const Columns& update_columns,
                                 std::string_view update_condition,
                                 std::map<std::string_view, std::string_view> column_overrides) {
        if (with_copy_) {
            throw std::runtime_error("ON CONFLICT not supported with COPY mode");
        }
        if (update_columns.size() == 0) {
            throw std::runtime_error("ON CONFLICT DO UPDATE requires at least one update column");
        }
        conflict_action_ = ConflictAction::DoUpdate;
        conflict_target_ = std::move(conflict_target);
        update_condition_ = std::move(update_condition);
        update_columns_.clear();
        update_columns_.reserve(update_columns.size());
        for (const auto& col : update_columns) {
            update_columns_.emplace_back(col);
        }
        column_overrides_.clear();
        for (const auto& [col, expr] : column_overrides) {
            column_overrides_.emplace(std::string(col), std::string(expr));
        }
        buildConflictClause();
    }

    void buildConflictClause() {
      std::ostringstream conflict_stream;

      if (conflict_action_ != ConflictAction::None) {
          conflict_stream << " ON CONFLICT ";

          if (!conflict_target_.empty()) {
              conflict_stream << conflict_target_ << " ";
          }

          if (conflict_action_ == ConflictAction::DoNothing) {
              conflict_stream << "DO NOTHING";
          } else if (conflict_action_ == ConflictAction::DoUpdate) {
              conflict_stream << "DO UPDATE SET ";
              bool first = true;
              for (const auto& col : update_columns_) {
                  if (!first) conflict_stream << ", ";
                  auto override_it = column_overrides_.find(col);
                  if (override_it != column_overrides_.end()) {
                      conflict_stream << col << " = " << override_it->second;
                  } else {
                      conflict_stream << col << " = EXCLUDED." << col;
                  }
                  first = false;
              }
              if (!update_condition_.empty()) {
                  conflict_stream << " WHERE " << update_condition_;
              }
          }
      }

      conflict_clause_ = conflict_stream.str();
    }

    void initializeStream() {
        if (with_copy_) {
            copy_stream_.emplace(pqxx::stream_to::table(target_.transaction(), {table_name_}, column_names_));
            return;
        }

        insert_stream_.str("");
        insert_stream_.clear();
        is_first_row_ = true;

        // Build INSERT part
        insert_stream_ << "INSERT INTO " << table_name_ << " (";
        bool first = true;
        for (const auto& col : column_names_) {
          if (!first) insert_stream_ << ", ";
          insert_stream_ << col;
          first = false;
        }
        insert_stream_ << ") VALUES ";
    }

public:
    template <typename ...T>
    void insert_row(std::tuple<T...> row) {
      if (std::tuple_size<decltype(row)>::value != column_names_.size()) {
        throw std::runtime_error("row size doesn't match column names size");
      }
      if (target_.batch()) {
        rows_.write(row);
        return;
      }
      if (with_copy_) {
        copy_stream_->write_row(row);
        return;
      }

      if (conflict_clause_added_) {
        throw std::runtime_error("can't insert row after conflict clause");
      }

      if (!is_first_row_) {
        insert_stream_ << ",";
      }
      is_first_row_ = false;

      insert_stream_ << "(";
      bool first = true;
      std::apply([&](const auto&... args) {
        ((insert_stream_ << (first ? "" : ",") << target_.transaction().quote(args), first = false), ...);
      }, row);
      insert_stream_ << ")";
    }

    template <typename Row>
    auto insert_row(const Row& row) -> decltype(row.as_tuple(), void()) {
      insert_row(row.as_tuple());
    }

    std::string get_str() {
      if (with_copy_) {
        throw std::runtime_error("get_str not supported with COPY mode");
      }
      if (is_first_row_) {
        return "";
      }
      if (!conflict_clause_added_) {
        insert_stream_ << conflict_clause_ << ";";
        conflict_clause_added_ = true;
      }
      return insert_stream_.str();
    }

    void finish_prepared(PreparedCopyBatch::Data data) {
      if (!target_.batch()) throw std::logic_error("Expected a prepared COPY target");
      target_.batch()->append(table_name_, pqxx::separated_list(", ", column_names_), conflict_clause_, std::move(data));
    }

    void finish() {
      if (target_.batch()) {
        finish_prepared(rows_.take());
        return;
      }
      if (with_copy_) {
        copy_stream_->complete();
        return;
      }
      if (is_first_row_) {
        return;
      }

      target_.transaction().exec0(get_str());
    }
};

inline void configure_block_aggregates_upsert(PopulateTableStream& stream) {
    // Both schemas use blocks_pkey; only the newer PK includes mc_block_seqno.
    stream.setConflictDoUpdateOnConstraint("blocks_pkey",
        {"transaction_fees", "import_fees", "created", "burned", "global_balance", "out_msg_queue_size"},
        "blocks.transaction_fees IS DISTINCT FROM EXCLUDED.transaction_fees OR "
        "blocks.import_fees IS DISTINCT FROM EXCLUDED.import_fees OR "
        "blocks.created IS DISTINCT FROM EXCLUDED.created OR "
        "blocks.burned IS DISTINCT FROM EXCLUDED.burned OR "
        "blocks.global_balance IS DISTINCT FROM EXCLUDED.global_balance OR "
        "blocks.out_msg_queue_size IS DISTINCT FROM EXCLUDED.out_msg_queue_size");
}
