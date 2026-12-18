#include "ClassifierFailure.h"

#include <exception>
#include <iostream>
#include <new>
#include <stdexcept>
#include <string>

namespace {

int failures = 0;

void check(bool ok, const char *description) {
  if (!ok) {
    std::cerr << "FAIL: " << description << '\n';
    ++failures;
  }
}

template <class Exception>
std::exception_ptr capture(Exception exception) {
  try {
    throw exception;
  } catch (...) {
    return std::current_exception();
  }
}

template <class Expected>
void check_propagates(std::exception_ptr error, const char *description) {
  try {
    mch::classifier_failure_reason(error, "sql: ", "exception: ");
  } catch (const Expected &) {
    return;
  } catch (...) {
    check(false, description);
    return;
  }
  check(false, description);
}

}  // namespace

int main() {
  const std::string prefix(197, 'x');
  check(mch::bounded_reason(prefix + "€!") == prefix + "€", "keep a character ending at byte 200");
  check(mch::bounded_reason(prefix + "🙂!") == prefix, "omit a character crossing byte 200");
  check(mch::bounded_reason("до\xff после\r\nnext") == "до? после", "preserve text around an invalid byte");
  check(mch::bounded_reason(std::string("a\0b\nc", 5)) == "a?b", "replace NUL and stop at newline");

  const auto rejected = capture(pqxx::unique_violation{"duplicate key", "INSERT", "23505"});
  check(mch::classifier_failure_reason(rejected, "sql: ", "exception: ") ==
            "sql: 23505 duplicate key",
        "23505 yields a reason");
  check(mch::classifier_failure_reason(
            capture(pqxx::data_exception{"division by zero", "INSERT", "22012"}),
            "sql: ", "exception: ") == "sql: 22012 division by zero",
        "22012 yields a reason");
  check(mch::classifier_failure_reason(
            capture(pqxx::sql_error{"program limit exceeded", "INSERT", "54001"}),
            "sql: ", "exception: ") == "sql: 54001 program limit exceeded",
        "54001 yields a reason");

  check_propagates<pqxx::serialization_failure>(
      capture(pqxx::serialization_failure{"serialization failure", "INSERT", "40001"}),
      "40001 propagates");
  check_propagates<pqxx::undefined_table>(
      capture(pqxx::undefined_table{"undefined table", "INSERT", "42P01"}),
      "42P01 propagates");
  check_propagates<pqxx::broken_connection>(capture(pqxx::broken_connection{"lost connection"}),
                                             "broken_connection propagates");
  check_propagates<pqxx::in_doubt_error>(capture(pqxx::in_doubt_error{"unknown outcome"}),
                                          "in_doubt_error propagates");
  check_propagates<std::bad_alloc>(capture(std::bad_alloc{}), "bad_alloc propagates");
  check(mch::classifier_failure_reason(capture(std::runtime_error{"bad json"}),
                                       "sql: ", "exception: ") == "exception: bad json",
        "std::exception yields a reason");

  check(mch::is_connection_error(capture(pqxx::broken_connection{"lost connection"})),
        "broken_connection is connection error");
  check(mch::is_connection_error(capture(pqxx::in_doubt_error{"unknown outcome"})),
        "in_doubt_error is connection error");
  check(mch::is_connection_error(capture(pqxx::sql_error{"admin shutdown", "INSERT", "57P01"})),
        "57P01 is connection error");
  check(mch::is_connection_error(capture(pqxx::sql_error{"crash shutdown", "INSERT", "57P02"})),
        "57P02 is connection error");
  check(mch::is_connection_error(capture(pqxx::sql_error{"cannot connect now", "INSERT", "57P03"})),
        "57P03 is connection error");
  check(!mch::is_connection_error(capture(pqxx::sql_error{"statement timeout", "INSERT", "57014"})),
        "57014 is not connection error");
  check(!mch::is_connection_error(capture(pqxx::sql_error{"deadlock", "INSERT", "40P01"})),
        "40P01 is not connection error");
  check(!mch::is_connection_error(capture(pqxx::sql_error{"lock timeout", "INSERT", "55P03"})),
        "55P03 is not connection error");
  check(!mch::is_connection_error(capture(std::runtime_error{"other"})),
        "std::runtime_error is not connection error");

  if (failures != 0) return 1;
  std::cout << "classifier_failure: OK\n";
  return 0;
}
