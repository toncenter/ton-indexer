#include "PgtonAddress.h"

#include "td/utils/misc.h"

#include <charconv>
#include <cstdint>
#include <stdexcept>

namespace pgton {
namespace {

constexpr std::uint32_t kNone = 0x80000000, kVar = 0x80010000, kExt = 0x80020000;

template <typename T>
T decimal(std::string_view& raw) {
  T n;
  const auto end = raw.data() + raw.size();
  auto [ptr, ec] = std::from_chars(raw.data(), end, n);
  if (ec != std::errc{} || ptr == end || *ptr != ':') throw std::runtime_error("Invalid address component");
  raw.remove_prefix(ptr - raw.data() + 1);
  return n;
}

void append_word(std::string& out, std::uint32_t n) {
  for (int shift = 24; shift >= 0; shift -= 8) out.push_back(static_cast<char>(n >> shift));
}

void append_workchain(std::string& out, std::uint32_t wc) {
  const auto prefix = wc & 0xffff0000;
  if (wc == kNone || prefix == kVar || prefix == kExt)
    throw std::runtime_error("Reserved workchain in standard address");
  append_word(out, wc);
}

}  // namespace

void append_address(std::string& out, const block::StdAddress& address) {
  append_workchain(out, address.workchain);
  out.append(address.addr.as_slice().data(), 32);
}

std::string address_bytes(std::string_view raw, std::string* canonical) {
  std::string out;
  out.reserve(36);
  if (raw == "addr_none") {
    if (canonical) *canonical = raw;
    append_word(out, kNone);
    return out;
  }
  unsigned bits = 256;
  if (raw.starts_with("var$") || raw.starts_with("ext$")) {
    const bool var = raw.starts_with("var$");
    raw.remove_prefix(4);
    const auto wc = var ? decimal<std::int32_t>(raw) : 0;
    bits = decimal<unsigned>(raw);
    if (bits > 511) throw std::runtime_error("Invalid address length");
    append_word(out, (var ? kVar : kExt) | bits);
    if (var) append_word(out, wc);
    if (canonical) {
      *canonical = var ? "var$" + std::to_string(wc) + ":" : "ext$";
      *canonical += std::to_string(bits) + ":";
    }
  } else {
    const auto wc = decimal<std::int32_t>(raw);
    append_workchain(out, wc);
    if (canonical) *canonical = std::to_string(wc) + ":";
  }
  if (raw.size() != (bits + 3) / 4) throw std::runtime_error("Invalid address length");
  auto bytes = raw.size() % 2 ? td::hex_decode(std::string(raw) + "0") : td::hex_decode(td::Slice(raw.data(), raw.size()));
  if (bytes.is_error()) throw std::runtime_error("Invalid address hex");
  if (bits % 8 && (bytes.ok().back() & (0xff >> (bits % 8))))
    throw std::runtime_error("Nonzero address padding");
  out += bytes.ok();
  if (canonical) {
    for (char c : raw) canonical->push_back(c >= 'a' && c <= 'f' ? c - 'a' + 'A' : c);
  }
  return out;
}

}  // namespace pgton
