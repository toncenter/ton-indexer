// Host predicate and fn bindings. The IR loader gates matcher runnability on
// this registry: a matcher is runnable iff all its pred names are registered;
// missing names become its skip reason.
#pragma once

#include "ExprRuntime.h"
#include "Value.h"

#include <map>
#include <string>
#include <vector>

namespace mch {

struct Block;     // BlockTree.h
struct BuildEnv;  // BuildRuntime.h

using HostPredFn = bool (*)(const Block *);

// Registered predicate implementations, name -> fn.
const std::map<std::string, HostPredFn> &host_predicates();

// Host `fn` implementations: the build-time escape hatch. After fixed arity
// is validated, arguments pass through unchanged and a null arg is not
// short-circuited. Signature takes the BuildEnv so a fn can reach env.lookups
// / env.consumed. Ordinary host errors, including VmError, and faulted results
// are clean match rejections. Resource and other VM infrastructure exceptions
// propagate.
// Returning Null likewise rejects when the spec `reject when`s the null.
using HostFn = EvalResult (*)(BuildEnv &, const std::vector<Value> &);

struct HostFnEntry {
  HostFn fn;
  int arity;
};

// Registered host fns, name -> fn. The IR loader / build_skip_reason gate a
// matcher's inclusion on this registry.
const std::map<std::string, HostFnEntry> &host_fns();

// Resolve a generated call site's fixed name once. A missing name returns
// nullptr and rt_call_hostfn reports the usual runtime fault.
const HostFnEntry *find_hostfn(const std::string &name);

// Host `shape` implementations: a post-build topology pass run from
// ClassifyCore::try_build after merge as the last build step. Registration
// keeps build_skip_reason from reporting a registered shaper as missing.
struct ShaperMatch {
  std::vector<Block *> consumed;  // match consumed set (`match.consumed`)
};

using HostShaperFn = void (*)(Block *produced, const ShaperMatch &m);

// Registered host shapers, name -> fn.
const std::map<std::string, HostShaperFn> &host_shapers();

}  // namespace mch
