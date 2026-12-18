#pragma once

#include "StateWriter.h"
#include "PostgresBatch.h"

namespace state {

// Invoked on a CPU actor. All references into the parsed input expire before BEGIN.
td::actor::Task<PreparedCopyBatch> prepare_delta(Blocks blocks, WriterOptions options);

}  // namespace state
