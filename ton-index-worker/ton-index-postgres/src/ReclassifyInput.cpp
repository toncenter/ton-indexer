#include "ReclassifyPostgres.h"

#include "td/utils/base64.h"

#include <algorithm>
#include <charconv>
#include <fstream>
#include <stdexcept>

namespace mch::tasks {
std::optional<td::Bits256> decode_trace_id(const std::string &id) {
  auto raw = td::base64_decode(id);
  if (raw.is_error() || raw.ok().size() != 32 || td::base64_encode(raw.ok()) != id) return std::nullopt;
  td::Bits256 decoded;
  decoded.as_slice().copy_from(td::Slice(raw.ok()));
  return decoded;
}

namespace {
Seqno number(std::string_view value) {
  Seqno n{};
  auto result = std::from_chars(value.data(), value.data() + value.size(), n);
  if (result.ec != std::errc{} || result.ptr != value.data() + value.size() || n == 0 || n >= INT32_MAX)
    throw std::invalid_argument("expected integer in 1..2147483646");
  return n;
}

}  // namespace

std::uint64_t enqueue(const Config &config, const Selection &input) {
  Database db(config);
  pqxx::connection primary(config.primary);
  pqxx::work tx(primary);
  // Serialize loaders only. A worker can continue draining the existing queue.
  tx.exec("SELECT pg_advisory_xact_lock(hashtext('_classifier_tasks.enqueue'))");
  if (input.kind == Selection::repair) {
    auto result = tx.exec(
        "INSERT INTO _classifier_tasks(mc_seqno) SELECT k FROM generate_series($1::int,$2::int) AS s(k) "
        "WHERE NOT EXISTS (SELECT 1 FROM _classifier_tasks t WHERE t.mc_seqno=k AND t.trace_id IS NULL)",
        pqxx::params{input.first, input.last});
    tx.commit();
    return result.affected_rows();
  }

  // Deduplicate across chunks and publish only after validating the entire input.
  tx.exec("CREATE TEMP TABLE selected_traces(trace_id tonhash PRIMARY KEY, sort_seqno int) ON COMMIT DROP");
  std::vector<Target> targets;
  std::vector<Seqno> ends;
  std::vector<std::string> ids;
  std::vector<Seqno> starts;
  auto flush = [&] {
    if (input.kind == Selection::traces) {
      db.resolve(targets);
      for (auto &t : targets) {
        ids.push_back(std::move(*t.trace));
        starts.push_back(t.start());
      }
      targets.clear();
    } else {
      for (const auto &row : db.expand(std::move(ends))) {
        if (row.mc_seqno_start < input.first) continue;
        ids.push_back(td::base64_encode(row.trace_id.as_slice()));
        starts.push_back(row.mc_seqno_start);
      }
      ends.clear();
    }
    tx.exec("INSERT INTO selected_traces SELECT id,NULLIF(k,0) FROM unnest($1::tonhash[],$2::int[]) AS s(id,k) "
            "ON CONFLICT DO NOTHING", pqxx::params{ids, starts});
    ids.clear();
    starts.clear();
  };
  if (input.kind == Selection::range) {
    for (Seqno k = input.first; k <= input.last; ++k) {
      ends.push_back(k);
      if (ends.size() == 256) flush();
    }
  } else {
    std::ifstream file(input.file);
    if (!file) throw std::invalid_argument("cannot open " + input.file);
    std::size_t n = 0;
    bool any = false;
    for (std::string line; std::getline(file, line);) {
      ++n;
      if (line.ends_with('\r')) line.pop_back();
      if (line.empty()) continue;
      any = true;
      try {
        if (input.kind == Selection::blocks) {
          ends.push_back(number(line));
        } else {
          auto tab = line.find('\t');
          auto id = line.substr(0, tab);
          if (!decode_trace_id(id)) throw std::invalid_argument("invalid base64 trace_id");
          if (tab == std::string::npos) {
            targets.emplace_back().trace = std::move(id);
          } else {
            ids.push_back(std::move(id));
            starts.push_back(number(std::string_view(line).substr(tab + 1)));
          }
        }
      } catch (const std::invalid_argument &e) {
        throw std::invalid_argument(input.file + ":" + std::to_string(n) + ": " + e.what());
      }
      if (ends.size() == 256 || targets.size() + ids.size() == 4096) flush();
    }
    if (file.bad() || !file.eof() || !any) throw std::invalid_argument("empty or unreadable " + input.file);
  }
  if (!targets.empty() || !ends.empty() || !ids.empty()) flush();
  tx.exec("ANALYZE selected_traces");
  auto result = tx.exec(
      "INSERT INTO _classifier_tasks(trace_id,trace_sort_seqno) SELECT s.trace_id,s.sort_seqno FROM selected_traces s "
      "WHERE NOT EXISTS (SELECT 1 FROM _classifier_tasks t WHERE t.trace_id=s.trace_id) "
      "ORDER BY s.sort_seqno,s.trace_id");
  tx.commit();
  return result.affected_rows();
}

}  // namespace mch::tasks
