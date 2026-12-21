#pragma once

#include <pqxx/pqxx>
#include <stdexcept>
#include <string>

namespace storage {

inline constexpr char pgton_version[] = "0.2";

inline void require_pgton(pqxx::dbtransaction& txn) {
  const auto count = txn.query_value<int>(R"SQL(
    SELECT count(*)
    FROM pg_extension e
    JOIN pg_depend d ON d.refclassid = 'pg_extension'::regclass AND d.refobjid = e.oid
                    AND d.classid = 'pg_type'::regclass AND d.deptype = 'e'
    JOIN pg_type t ON t.oid = d.objid AND t.typnamespace = e.extnamespace
    WHERE e.extname = 'pgton' AND e.extversion = $1 AND e.extnamespace = 'public'::regnamespace
      AND t.typtype = 'b' AND (t.typname, t.typlen) IN (('tonhash', 32), ('tonaddr', -1), ('tonbytes', -1))
  )SQL", pqxx::params{pgton_version});
  if (count != 3) {
    throw std::runtime_error(std::string("Expected pgton ") + pgton_version +
                             " with native tonhash, tonaddr and tonbytes in public. Reindex into a fresh database.");
  }
}

}  // namespace storage
