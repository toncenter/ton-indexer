#pragma once

#include "IndexData.h"
#include "PostgresBatch.h"
#include "td/utils/buffer.h"

#include <cstdint>
#include <optional>

// Only types used by the binary COPY column lists have encoders here.
class CopyBinaryRows {
 public:
  struct Jsonb {
    std::string_view text;
  };
  struct Numeric {
    std::string digits;
    unsigned precision;
  };
  struct Array {
    std::uint32_t element_oid;
    const std::vector<std::string>& elements;
  };

  template <typename... Fields>
  static void write_to(std::string& out, const Fields&... fields) {
    put16(out, sizeof...(fields));
    (field(out, fields), ...);
  }

  template <typename... Fields>
  void write(const Fields&... fields) {
    write_to(chunk(), fields...);
  }

  void append_rows(std::string_view rows) {
    if (!rows.empty()) chunk().append(rows);
  }

  void append(CopyBinaryRows part) {
    for (auto& chunk : part.chunks_) chunks_.push_back(std::move(chunk));
  }

  PreparedCopyBatch::Data take() {
    if (chunks_.empty()) return {};
    // Frame once, after combining all CPU-prepared parts.
    auto& header = *chunks_.emplace(chunks_.begin(), "PGCOPY\n\377\r\n", 11);
    put32(header, 0);  // Flags
    put32(header, 0);  // Extension length
    put16(chunks_.back(), 0xffff);
    return {std::make_shared<PreparedCopyBatch::Chunks>(std::move(chunks_)), true};
  }

 private:
  PreparedCopyBatch::Chunks chunks_;

  std::string& chunk() {
    if (chunks_.empty() || chunks_.back().size() >= 65536) chunks_.emplace_back().reserve(65536);
    return chunks_.back();
  }

  static void put16(std::string& out, std::uint16_t n) {
    out.push_back(static_cast<char>(n >> 8));
    out.push_back(static_cast<char>(n));
  }

  static void put32(std::string& out, std::uint32_t n) {
    put16(out, n >> 16);
    put16(out, n);
  }

  static void int4(std::string& out, std::size_t n) {
    if (n > INT32_MAX) throw std::overflow_error("COPY integer out of range");
    put32(out, n);
  }

  static void field(std::string& out, std::uint32_t n) {
    put32(out, 4);
    int4(out, n);
  }

  static void field(std::string& out, std::uint64_t n) {
    if (n > INT64_MAX) throw std::overflow_error("COPY bigint out of range");
    field(out, static_cast<std::int64_t>(n));
  }

  static void field(std::string& out, std::int64_t n) {
    put32(out, 8);
    put32(out, static_cast<std::uint64_t>(n) >> 32);
    put32(out, n);
  }

  static void field(std::string& out, bool value) {
    put32(out, 1);
    out.push_back(value);
  }

  static void field(std::string& out, std::string_view bytes) {
    int4(out, bytes.size());
    out.append(bytes);
  }

  static void field(std::string& out, const td::BufferSlice& bytes) {
    auto view = bytes.as_slice();
    field(out, std::string_view(view.data(), view.size()));
  }

  static void field(std::string& out, Jsonb json) {
    int4(out, json.text.size() + 1);
    out.push_back(1);
    out.append(json.text);
  }

  static void field(std::string& out, const td::Bits256& hash) {
    put32(out, 32);
    out.append(hash.as_slice().data(), 32);
  }

  static void field(std::string& out, const block::StdAddress& address) {
    const auto wc = static_cast<std::uint32_t>(address.workchain);
    if (wc == 0x80000000 || (wc >> 16) == 0x8001 || (wc >> 16) == 0x8002) {
      throw std::invalid_argument("Reserved workchain in standard address");
    }
    put32(out, 36);
    put32(out, wc);
    out.append(address.addr.as_slice().data(), 32);
  }

  static void field(std::string& out, const td::RefInt256& amount) {
    if (amount.is_null()) return put32(out, UINT32_MAX);
    field(out, Numeric{amount->to_dec_string(), 38});
  }

  static void field(std::string& out, const Numeric& amount) {
    std::string_view digits(amount.digits);
    const bool negative = digits.starts_with('-');
    if (negative) digits.remove_prefix(1);
    if (digits.empty() || digits.size() > amount.precision || digits.find_first_not_of("0123456789") != digits.npos) {
      throw std::overflow_error("Invalid COPY numeric");
    }
    // PostgreSQL numeric is big-endian base 10000, with weight measured from the units group.
    const auto groups = digits == "0" ? 0 : (digits.size() + 3) / 4;
    put32(out, 8 + groups * 2);
    put16(out, groups);
    put16(out, groups ? groups - 1 : 0);
    put16(out, negative ? 0x4000 : 0);
    put16(out, 0);
    for (auto count = groups; count; --count) {
      const auto width = digits.size() - (count - 1) * 4;
      std::uint16_t group = 0;
      for (char c : digits.substr(0, width)) group = group * 10 + (c - '0');
      put16(out, group);
      digits.remove_prefix(width);
    }
  }

  static void field(std::string& out, Array array) {
    std::size_t length = array.elements.empty() ? 12 : 20;
    for (const auto& element : array.elements) length += 4 + element.size();
    int4(out, length);
    put32(out, array.elements.empty() ? 0 : 1);
    put32(out, 0);
    put32(out, array.element_oid);
    if (array.elements.empty()) return;
    int4(out, array.elements.size());
    put32(out, 1);
    for (const auto& element : array.elements) field(out, element);
  }

  static void field(std::string& out, const std::vector<unsigned long long>& methods) {
    if (methods.size() > (INT32_MAX - 20) / 12) throw std::overflow_error("COPY bigint array too large");
    put32(out, methods.empty() ? 12 : 20 + 12 * methods.size());
    put32(out, methods.empty() ? 0 : 1);
    put32(out, 0);
    put32(out, 20);  // INT8OID
    if (methods.empty()) return;
    put32(out, methods.size());
    put32(out, 1);
    for (auto method : methods) field(out, static_cast<std::uint64_t>(method));
  }

  template <typename T>
  static void field(std::string& out, const std::optional<T>& value) {
    if (value) field(out, *value);
    else put32(out, UINT32_MAX);
  }
};
