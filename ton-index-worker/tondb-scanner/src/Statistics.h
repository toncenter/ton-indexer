#pragma once
#include <algorithm>
#include <array>
#include <atomic>
#include <cassert>
#include <cstddef>
#include <cstdint>
#include <limits>
#include <mutex>
#include <string>
#include <string_view>
#include <type_traits>
#include <unordered_map>
#include <vector>

#include "td/utils/ThreadLocalStorage.h"

constexpr size_t bucketCount() { 
  size_t count = 2; // 1 and 2
  double bucket_val = 2.0;
  constexpr double max = static_cast<double>(std::numeric_limits<uint64_t>::max());
  while ((bucket_val = 1.5 * bucket_val) <= max) {
    ++count;
  }
  return count;
};

consteval auto bucketValues() {
  std::array<uint64_t, bucketCount()> bucketValues;
  bucketValues[0] = 1;
  bucketValues[1] = 2;
  size_t i = 1;
  double bucket_val = static_cast<double>(bucketValues[i++]);
  constexpr double max = static_cast<double>(std::numeric_limits<uint64_t>::max());
  while ((bucket_val = 1.5 * bucket_val) <= max) {
    bucketValues[i++] = static_cast<uint64_t>(bucket_val);
  }
  if (bucketCount() != i) {
    throw "bucketValues() does not match bucketCount()";
  }
  return bucketValues;
}

class HistogramBucketMapper
{
public:
  consteval HistogramBucketMapper() : bucketValues_(bucketValues()) {}

  size_t IndexForValue(const uint64_t value) const {
    auto beg = bucketValues_.begin();
    auto end = bucketValues_.end();
    if (value >= LastValue())
      return end - beg - 1; // bucketValues_.size() - 1
    else
      return std::lower_bound(beg, end, value) - beg;
  }

  constexpr uint64_t LastValue() const { return bucketValues_.back(); }
  constexpr uint64_t FirstValue() const { return bucketValues_.front(); }
  constexpr uint64_t BucketCount() const { return bucketValues_.size(); }

  uint64_t BucketLimit(const size_t bucketNumber) const {
    assert(bucketNumber < BucketCount());
    return bucketValues_[bucketNumber];
  }

private:
  std::invoke_result_t<decltype(&bucketValues)> bucketValues_;
};

constexpr HistogramBucketMapper bucketMapper;

class HistogramImpl {
public:
  HistogramImpl() = default;
  void add(uint64_t duration, size_t count = 1);
  uint64_t get_count() const;
  uint64_t get_sum() const;
  double compute_percentile(double percentile) const;
  uint64_t get_max() const;
  void merge(const HistogramImpl &other);
  void reset();

private:
  std::atomic<uint64_t> count_{0};
  std::atomic<uint64_t> sum_{0};
  std::atomic<uint64_t> min_{0};
  std::atomic<uint64_t> max_{0};
  std::vector<uint64_t> bucket_limits_;
  std::atomic<uint64_t> buckets_[bucketCount()];
  mutable std::mutex mutex_;

  static void update_max(std::atomic<uint64_t> &max, uint64_t value);
  static void update_min(std::atomic<uint64_t> &min, uint64_t value);
};

enum Ticker : uint32_t {
  SEQNO_FETCH_ERROR = 0,
  INSERT_CONFLICT,
  EMULATE_TRACE_ERROR,
  TRACE_PROCESSOR_QUEUE_FULL,

  DB_EVENT_MC_BLOCK_APPLIED,
  DB_EVENT_CATCH_UP,

  EMULATE_SRC_REDIS,
  EMULATE_SRC_OVERLAY,
  EMULATE_SRC_BLOCKS,
  ELECTOR_COMPARE_ERROR,
  ELECTOR_COMPARE_CHANGED,
  ELECTOR_COMPARE_UNCHANGED,
  ELECTOR_ELECTION_TRIGGER,
  ELECTOR_PARTICIPANT_GETTER,
  DETECTOR_STARTED,
  DETECTOR_SKIPPED,
  DETECTOR_FILTER_FALLBACK,
  LOOKUP_ACCOUNT_HIT,
  LOOKUP_ACCOUNT_MISS,
  LOOKUP_ACCOUNT_COALESCED,
  LOOKUP_ACCOUNT_EVICTION,
  LOOKUP_ACCOUNT_BYPASS,
  LOOKUP_ACCOUNT_ERROR,
  ELECTOR_ROUND_UNSUPPORTED,
  ELECTOR_ROUND_LEGACY_IDS,
  STATE_UPDATE_HIT,
  STATE_UPDATE_MISS,
  STATE_UPDATE_CELLS,
  STATE_UPDATE_OVERSIZED,
  STATE_UPDATE_ERROR,
  TICKERS_COUNT
};

enum Histogram : uint32_t {
  PROCESS_SEQNO = 0,

  CATCH_UP_WITH_PRIMARY,
  FETCH_SEQNO,
  
  PARSE_SEQNO,
  PARSE_BLOCK,
  PARSE_TRANSACTION,
  PARSE_ACCOUNT_STATE,
  PARSE_CONFIG,
  BUILD_STATE_UPDATE,
  
  TRACE_ASSEMBLER_GC_STATE,
  TRACE_ASSEMBLER_SAVE_STATE,
  TRACE_ASSEMBLER_PROCESS_BLOCK,

  DETECT_INTERFACES_SEQNO,
  DETECT_ACTIONS_SEQNO,
  LOOKUP_ACCOUNT,

  INSERT_SEQNO,
  INSERT_BATCH_CONNECT,
  INSERT_BATCH_KVROCKS,
  INSERT_BATCH_KVROCKS_PREPARE,
  INSERT_BATCH_KVROCKS_EXEC,
  INSERT_BATCH_EXEC_DATA,
  INSERT_BATCH_EXEC_STATES,
  INSERT_BATCH_COMMIT,
  INSERT_BATCH_CLASSIFY,

  EMULATE_TRACE,
  CLASSIFY_TRACE,
  INSERT_TRACE,
  
  HISTOGRAMS_COUNT
};

const std::unordered_map<uint32_t, std::string_view> ticker_names = {
    {SEQNO_FETCH_ERROR, "indexer.seqno.fetch.error"},
    {INSERT_CONFLICT, "indexer.insert.conflict"},
    {EMULATE_TRACE_ERROR, "emulator.emulate.trace.error"},
    {TRACE_PROCESSOR_QUEUE_FULL, "emulator.trace_processor.queue_full"},
    {DB_EVENT_MC_BLOCK_APPLIED, "indexer.db_event.mc_block_applied"},
    {DB_EVENT_CATCH_UP, "indexer.db_event.catch_up"},
    {EMULATE_SRC_REDIS, "emulator.source.redis"},
    {EMULATE_SRC_OVERLAY, "emulator.source.overlay"},
    {EMULATE_SRC_BLOCKS, "emulator.source.blocks"},
    {ELECTOR_COMPARE_ERROR, "indexer.elector.compare.error"},
    {ELECTOR_COMPARE_CHANGED, "indexer.elector.compare.changed"},
    {ELECTOR_COMPARE_UNCHANGED, "indexer.elector.compare.unchanged"},
    {ELECTOR_ELECTION_TRIGGER, "indexer.elector.election.trigger"},
    {ELECTOR_PARTICIPANT_GETTER, "indexer.elector.participant_getter"},
    {DETECTOR_STARTED, "indexer.detector.started"},
    {DETECTOR_SKIPPED, "indexer.detector.skipped"},
    {DETECTOR_FILTER_FALLBACK, "indexer.detector.filter_fallback"},
    {LOOKUP_ACCOUNT_HIT, "indexer.lookup_account.cache.hit"},
    {LOOKUP_ACCOUNT_MISS, "indexer.lookup_account.cache.miss"},
    {LOOKUP_ACCOUNT_COALESCED, "indexer.lookup_account.cache.coalesced"},
    {LOOKUP_ACCOUNT_EVICTION, "indexer.lookup_account.cache.eviction"},
    {LOOKUP_ACCOUNT_BYPASS, "indexer.lookup_account.cache.bypass"},
    {LOOKUP_ACCOUNT_ERROR, "indexer.lookup_account.error"},
    {ELECTOR_ROUND_UNSUPPORTED, "indexer.elector.round.unsupported"},
    {ELECTOR_ROUND_LEGACY_IDS, "indexer.elector.round.ids_fallback"},
    {STATE_UPDATE_HIT, "indexer.state_update.hit"},
    {STATE_UPDATE_MISS, "indexer.state_update.miss"},
    {STATE_UPDATE_CELLS, "indexer.state_update.cells"},
    {STATE_UPDATE_OVERSIZED, "indexer.state_update.oversized"},
    {STATE_UPDATE_ERROR, "indexer.state_update.error"}
};
const std::unordered_map<uint32_t, std::string_view> histogram_names = {
    {PROCESS_SEQNO, "indexer.index.seqno.millis"},
    {CATCH_UP_WITH_PRIMARY, "indexer.catch_up_with_primary.millis"},
    {FETCH_SEQNO, "indexer.fetch.seqno.millis"},
    {PARSE_SEQNO, "indexer.parse.seqno.millis"},
    {PARSE_BLOCK, "indexer.parse.block.millis"},
    {PARSE_TRANSACTION, "indexer.parse.transaction.micros"},
    {PARSE_ACCOUNT_STATE, "indexer.parse.account_state.micros"},
    {PARSE_CONFIG, "indexer.parse.config.micros"},
    {BUILD_STATE_UPDATE, "indexer.state_update.build.micros"},
    {TRACE_ASSEMBLER_GC_STATE, "indexer.traceassembler.gc_state.micros"},
    {TRACE_ASSEMBLER_SAVE_STATE, "indexer.traceassembler.save_state.micros"},
    {TRACE_ASSEMBLER_PROCESS_BLOCK, "indexer.traceassembler.process_block.micros"},
    {DETECT_INTERFACES_SEQNO, "indexer.interfaces.seqno.millis"},
    {DETECT_ACTIONS_SEQNO, "indexer.actions.seqno.micros"},
    {LOOKUP_ACCOUNT, "indexer.lookup_account.micros"},
    {INSERT_SEQNO, "indexer.insert.seqno.millis"},
    {INSERT_BATCH_CONNECT, "indexer.insert.batch.connect.millis"},
    {INSERT_BATCH_KVROCKS, "indexer.insert.batch.kvrocks.millis"},
    {INSERT_BATCH_KVROCKS_PREPARE, "indexer.insert.batch.kvrocks_prepare.millis"},
    {INSERT_BATCH_KVROCKS_EXEC, "indexer.insert.batch.kvrocks_exec.millis"},
    {INSERT_BATCH_EXEC_DATA, "indexer.insert.batch.exec_data.millis"},
    {INSERT_BATCH_EXEC_STATES, "indexer.insert.batch.exec_states.millis"},
    {INSERT_BATCH_COMMIT, "indexer.insert.batch.commit.millis"},
    {INSERT_BATCH_CLASSIFY, "indexer.insert.batch.classify.millis"},
    {EMULATE_TRACE, "emulator.emulate.trace.millis"},
    {CLASSIFY_TRACE, "emulator.classify.trace.micros"},
    {INSERT_TRACE, "emulator.insert.trace.millis"},
};

class Statistics {
public:
  void record_time(Histogram hist, uint64_t duration, uint32_t count = 1);
  void record_count(Ticker ticker, uint64_t count = 1);
  std::string generate_report_and_reset();

private:
  struct StatisticsData {
    std::atomic_uint_fast64_t tickers_[TICKERS_COUNT] = {{0}};
    HistogramImpl histograms_[HISTOGRAMS_COUNT];
  };

  td::ThreadLocalStorage<StatisticsData> per_core_stats_;
};

extern Statistics g_statistics;
