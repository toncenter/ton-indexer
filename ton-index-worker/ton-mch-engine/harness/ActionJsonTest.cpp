#include "ActionJsonTest.h"

#include "ActionJson.h"
#include "ClassifyCore.h"
#include "GenMatchers.h"
#include "fixtures/FixtureLoader.h"
#include "fixtures/FixtureLookupSource.h"
#include "fixtures/IrJson.h"

#include "td/utils/JsonBuilder.h"

#include <cstdio>
#include <fstream>
#include <iterator>
#include <stdexcept>

namespace mch {
namespace {

using JsonType = td::JsonValue::Type;

void require(bool ok, const std::string &where, const std::string &reason) {
  if (!ok) throw std::runtime_error(where + ": " + reason);
}

td::JsonValue parse(std::string &json, const std::string &where) {
  auto result = td::json_decode(json);
  require(result.is_ok(), where, "invalid JSON");
  return result.move_as_ok();
}

}  // namespace

int run_actions_json_test() {
  try {
    std::ifstream input(MCH_ACTION_FIXTURES);
    require(input.good(), MCH_ACTION_FIXTURES, "cannot open fixture manifest");
    std::string manifest_json((std::istreambuf_iterator<char>(input)), std::istreambuf_iterator<char>());
    auto manifest = parse(manifest_json, MCH_ACTION_FIXTURES);
    const auto *fixtures = jfield(manifest, "fixtures");
    require(fixtures != nullptr && fixtures->type() == JsonType::Object &&
                fixtures->get_object().field_count() != 0, MCH_ACTION_FIXTURES, "empty fixture manifest");
    const auto &matchers = gen_matchers_ir();
    const auto setup = prepare_classify(matchers);
    require(setup.error.empty(), "classify", setup.error);
    std::size_t row_count = 0;
    for (const auto &[id, meta] : fixtures->get_object().field_values_) {
      const auto path = std::string(MCH_ACTION_TRACES) + "/" + id.str() + ".lz4";
      auto loaded = load_trace_context(path);
      require(loaded.is_ok(), path, "cannot load fixture");
      auto ctx = loaded.move_as_ok();
      FixtureLookupSource source(&ctx.trace.interfaces, &ctx.trace.code_hashes);
      auto result = classify_trace(ctx, matchers, setup, source);
      std::vector<Action> actions;
      for (const auto &row : result.failure ? result.fallback_rows : result.action_rows) {
        Action action;
        if (build_action(row, action)) actions.push_back(std::move(action));
      }
      if (!result.failure && result.unknown_trace) actions.push_back(create_unknown_action(ctx.trace));
      for (const auto &action : actions) {
        auto json = action_data_json(action);
        require(parse(json, action.action_id).type() == JsonType::Object, action.action_id, "expected data object");
      }
      row_count += actions.size();
    }
    require(row_count != 0, "fixtures", "no actions checked");
    Action action;
    action.action_id = "test";
    action.data = Value::make_dict({{"comment", Value::make_str(std::string("a\0b", 3))}});
    auto comment_json = action_data_json(action);
    require(comment_json.find("\\u0000") == std::string::npos,
            action.action_id + ".data.comment", "JSON contains escaped NUL");
    auto comment_row = parse(comment_json, action.action_id);
    require(jstr(comment_row, "comment") == "ab",
            action.action_id + ".data.comment", "NUL must be stripped");
    action.data = Value::make_dict({{"parent_gasless_action", Value::make_str(action.action_id)}});
    auto extra_json = action_data_json(action);
    auto extra_row = parse(extra_json, action.action_id);
    require(jstr(extra_row, "parent_gasless_action") == action.action_id,
            action.action_id + ".data", "populated data must round-trip exactly once");
    std::printf("PASS actions_json: %zu fixtures, %zu actions\n",
                fixtures->get_object().field_count(), row_count);
    return 0;
  } catch (const std::exception &error) {
    std::fprintf(stderr, "FAIL actions_json: %s\n", error.what());
    return 1;
  }
}

}  // namespace mch
