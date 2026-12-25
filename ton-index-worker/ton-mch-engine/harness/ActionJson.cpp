#include "ActionJson.h"

#include "td/utils/JsonBuilder.h"
#include "td/utils/base64.h"
#include <algorithm>

namespace mch {
namespace {

std::string value_json(const Value &v) {
  td::JsonBuilder jb;
  {
    auto out = jb.enter_value();
    switch (v.t) {
      case VType::Null:
      case VType::Block:
        out << td::JsonNull();
        break;
      case VType::Bool:
        out << td::JsonBool(v.boolean);
        break;
      case VType::Int:
      case VType::Amount:
        if (v.num.is_null()) out << td::JsonNull();
        else out << v.num->to_dec_string();
        break;
      case VType::Str:
        if (v.str.find('\0') == std::string::npos) out << v.str;
        else {
          auto text = v.str;
          std::erase(text, '\0');
          out << text;
        }
        break;
      case VType::Account:
        if (v.addr_none) out << td::JsonNull();
        else out << canonicalize_or_passthrough(v.str);
        break;
      case VType::Asset:
        if (v.is_ton || !v.has_jetton) out << td::JsonNull();
        else out << canonicalize_or_passthrough(v.str);
        break;
      case VType::Bytes:
        out << td::base64_encode(td::Slice(v.str));
        break;
      case VType::Cell: {
        auto boc = td_boc_serialize_crc(v.cell);
        if (boc.is_error()) out << td::JsonNull();
        else out << td::base64_encode(td::Slice(boc.ok()));
        break;
      }
      case VType::List: {
        auto array = out.enter_array();
        for (const auto &item : *v.items) array << td::JsonRaw(value_json(item));
        break;
      }
      case VType::Dict:
      case VType::Obj: {
        auto object = out.enter_object();
        for (const auto &[key, val] : *v.fields) object(key, td::JsonRaw(value_json(val)));
        break;
      }
    }
  }
  return jb.string_builder().as_cslice().str();
}

}  // namespace

std::string action_data_json(const Action &a) {
  return omitted(a.data) ? "{}" : value_json(a.data);
}

}  // namespace mch
