#pragma once

#include "ClassifyCore.h"
#include "CopyBinaryRows.h"

#include <span>

namespace mch {

struct ActionOids {
  static constexpr auto query = "SELECT 'tonhash'::regtype::oid, 'tonaddr'::regtype::oid";
  std::uint32_t hash, address;
};

// One trace, without COPY framing. The same bytes can be replayed in a smaller batch.
struct ActionRows {
  std::string actions, accounts;
  std::size_t action_count{}, account_count{};
  std::size_t size() const { return actions.size() + accounts.size(); }
};

ActionRows encode_actions(const schema::Trace& trace, std::span<const Action> actions, ActionOids oids);
ActionRows encode_capped(const schema::Trace& trace, const CappedTraceSummary& summary, ActionOids oids);

struct ActionCopy {
  std::string sql;
  std::shared_ptr<const PreparedCopyBatch::Chunks> chunks;
  std::size_t count;
};

class ActionBatch {
 public:
  void append(const ActionRows& rows);
  std::vector<ActionCopy> take(bool staging = false);

 private:
  CopyBinaryRows actions_, accounts_;
  std::size_t action_count_{}, account_count_{};
};

}  // namespace mch
