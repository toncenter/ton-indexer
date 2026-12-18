#include "TracePayloadBuffer.h"
#include "Classify.h"
#include "convert-utils.h"

#include <algorithm>
#include <utility>
#include <variant>

namespace mch {
namespace {
void free_payload(TracePayloadBuffer::Counters &counters, auto &entry) {
  counters.buffered_txs -= entry.txs.size();
  counters.buffered_memo_accounts -= entry.memo.size();
  entry.txs.clear();
  entry.txs.shrink_to_fit();
  entry.event_nodes = 0;
  TieredLookupSource::InterfaceMap{}.swap(entry.memo);
}

bool tx_aborted(const schema::Transaction &tx) {
  return std::visit([](const auto &descr) -> bool {
    if constexpr (requires { descr.aborted; }) {
      return descr.aborted;
    }
    return false;
  }, tx.description);
}

void record_capped_tx(CappedTraceSummary &summary, std::set<std::string> &accounts,
                      const schema::Transaction &tx) {
  ++summary.tx_count;
  if (tx_aborted(tx)) summary.success = false;
  accounts.insert(canonicalize_or_passthrough(convert::to_raw_address(tx.account)));
}

// One EventNode for the transaction plus one for each destination-less ext-out message.
std::size_t tx_event_nodes(const schema::Transaction &tx) {
  std::size_t count = 1;
  for (const auto &msg : tx.out_msgs) {
    if (!msg.destination) ++count;
  }
  return count;
}
}  // namespace

std::vector<ClassifyInput> TracePayloadBuffer::add_block(std::uint32_t mc_seqno, const ParsedBlock &block) {
  for (const auto &shard_block : block.blocks_) {
    for (const auto &tx : shard_block.transactions) {
      auto &entry = entries_[tx.trace_id];
      counters_.entries = entries_.size();
      counters_.peak_entries = std::max(counters_.peak_entries, counters_.entries);
      if (entry.sticky) {
        if (entry.capped_summary) {
          record_capped_tx(*entry.capped_summary, entry.capped_accounts, tx);
        }
        continue;
      }
      const std::size_t added_nodes = tx_event_nodes(tx);
      if (entry.txs.size() >= policy_.trace_cap ||
          added_nodes > policy_.event_node_cap - entry.event_nodes) {
        // A concurrent writer may still be inserting the start of this trace.
        auto &summary = entry.capped_summary.emplace();
        for (const auto &prev_tx : entry.txs) {
          record_capped_tx(summary, entry.capped_accounts, prev_tx);
        }
        record_capped_tx(summary, entry.capped_accounts, tx);
        entry.sticky = TraceOutcome::skipped_capped;
        ++counters_.capped;
        free_payload(counters_, entry);
        continue;
      }
      entry.txs.push_back(tx);
      entry.event_nodes += added_nodes;
      ++counters_.buffered_txs;
      if (merge_trace_interface_memo(entry.memo, tx, block.account_interfaces_)) {
        ++counters_.buffered_memo_accounts;
      }
    }
  }

  std::vector<ClassifyInput> inputs;
  for (const auto &trace : block.traces_) {
    auto it = entries_.find(trace.trace_id);
    if (trace.state == schema::Trace::State::pending) {
      continue;
    }
    ClassifyInput input{trace, {}, {}, std::nullopt};
    if (trace.state == schema::Trace::State::broken) {
      input.skipped = TraceOutcome::skipped_broken;
      ++counters_.broken;
      if (it != entries_.end()) free_payload(counters_, it->second);
    } else if (it == entries_.end()) {
      input.skipped = TraceOutcome::skipped_missing_root;
      ++counters_.missing_root;
    } else if (it->second.sticky) {
      input.skipped = *it->second.sticky;
      if (it->second.capped_summary) {
        it->second.capped_summary->accounts.assign(it->second.capped_accounts.begin(),
                                                   it->second.capped_accounts.end());
        input.capped_summary = std::move(it->second.capped_summary);
      }
    } else if (std::none_of(it->second.txs.begin(), it->second.txs.end(), [&](const auto &tx) {
                 return tx.hash == trace.trace_id;
               })) {
      input.skipped = TraceOutcome::skipped_missing_root;
      ++counters_.missing_root;
      free_payload(counters_, it->second);
    } else if (static_cast<std::int64_t>(it->second.txs.size()) != trace.nodes_) {
      input.skipped = TraceOutcome::skipped_incomplete;
      ++counters_.incomplete;
      free_payload(counters_, it->second);
    } else {
      std::stable_sort(it->second.txs.begin(), it->second.txs.end(),
                       [](const auto &left, const auto &right) { return left.lt < right.lt; });
      counters_.buffered_txs -= it->second.txs.size();
      counters_.buffered_memo_accounts -= it->second.memo.size();
      input.txs = std::move(it->second.txs);
      input.interfaces = std::move(it->second.memo);
      ++counters_.admitted;
    }
    if (it != entries_.end()) {
      entries_.erase(it);
    }
    inputs.push_back(std::move(input));
  }

  counters_.entries = entries_.size();
  return inputs;
}

void TracePayloadBuffer::seed(const td::Bits256 &trace_id, TraceOutcome outcome) {
  auto &entry = entries_[trace_id];
  free_payload(counters_, entry);
  entry.capped_summary.reset();
  entry.capped_accounts.clear();
  entry.sticky = outcome;
  counters_.entries = entries_.size();
  counters_.peak_entries = std::max(counters_.peak_entries, counters_.entries);
}

std::size_t TracePayloadBuffer::retain_pending(const std::vector<td::Bits256> &sorted_ids) {
  std::size_t erased = 0;
  for (auto it = entries_.begin(); it != entries_.end();) {
    if (!it->second.sticky && !std::binary_search(sorted_ids.begin(), sorted_ids.end(), it->first)) {
      counters_.buffered_txs -= it->second.txs.size();
      counters_.buffered_memo_accounts -= it->second.memo.size();
      it = entries_.erase(it);
      ++erased;
    } else {
      ++it;
    }
  }
  counters_.entries = entries_.size();
  return erased;
}

std::size_t TracePayloadBuffer::evict(std::size_t target_txs) {
  std::vector<std::pair<std::size_t, const td::Bits256 *>> victims;
  victims.reserve(entries_.size());
  for (const auto &[id, entry] : entries_) {
    if (!entry.sticky && !entry.txs.empty()) victims.emplace_back(entry.txs.size(), &id);
  }
  std::sort(victims.begin(), victims.end(),
            [](const auto &l, const auto &r) { return l.first > r.first; });
  std::size_t freed = 0, count = 0;
  for (const auto &[size, id] : victims) {
    if (freed >= target_txs) break;
    seed(*id, TraceOutcome::skipped_evicted);  // frees txs + memo, marks sticky
    ++counters_.evicted;
    freed += size;
    ++count;
  }
  return count;
}

}  // namespace mch
