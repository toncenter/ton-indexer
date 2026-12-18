#pragma once

#include "td/utils/utf8.h"

#include <pqxx/pqxx>

#include <algorithm>
#include <bit>
#include <exception>
#include <new>
#include <string>
#include <string_view>

namespace mch {

inline bool insert_rejected(const std::string &sqlstate) {
  return sqlstate.starts_with("22") || sqlstate.starts_with("23") || sqlstate.starts_with("54");
}

// Connection loss, ambiguous commit, and Postgres shutdown SQLSTATEs (57P*, excluding 57014 timeout).
inline bool is_connection_error(std::exception_ptr error) {
  try {
    std::rethrow_exception(error);
  } catch (const pqxx::broken_connection &) {
    return true;
  } catch (const pqxx::in_doubt_error &) {
    return true;
  } catch (const pqxx::sql_error &e) {
    return e.sqlstate().starts_with("57P");
  } catch (...) {
    return false;
  }
}

inline std::string bounded_reason(std::string_view reason) {
  constexpr std::size_t max_bytes = 200;
  std::string result;
  result.reserve(std::min(reason.size(), max_bytes));
  while (!reason.empty() && result.size() < max_bytes) {
    const auto first = static_cast<unsigned char>(reason.front());
    if (first == '\r' || first == '\n') break;
    if (first < 0x80) {
      result.push_back(first == 0 ? '?' : reason.front());
      reason.remove_prefix(1);
      continue;
    }
    const std::string glyph(reason.substr(0, std::countl_one(first)));
    if (!td::check_utf8(glyph)) {
      result.push_back('?');
      reason.remove_prefix(1);
      continue;
    }
    if (result.size() + glyph.size() > max_bytes) break;
    result += glyph;
    reason.remove_prefix(glyph.size());
  }
  return result;
}

inline std::string classifier_failure_reason(std::exception_ptr error,
                                             std::string_view sql_prefix,
                                             std::string_view exception_prefix) {
  try {
    std::rethrow_exception(error);
  } catch (const pqxx::broken_connection &) {
    throw;
  } catch (const pqxx::in_doubt_error &) {
    throw;
  } catch (const std::bad_alloc &) {
    throw;
  } catch (const pqxx::sql_error &e) {
    if (!insert_rejected(e.sqlstate())) throw;
    return bounded_reason(std::string(sql_prefix) + e.sqlstate() + " " + e.what());
  } catch (const std::exception &e) {
    return bounded_reason(std::string(exception_prefix) + e.what());
  } catch (...) {
    return bounded_reason(std::string(exception_prefix) + "unknown exception");
  }
}

}  // namespace mch
