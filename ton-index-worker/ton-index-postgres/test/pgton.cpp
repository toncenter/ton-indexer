#include <fstream>
#include <iostream>
#include <sstream>

#include "convert-utils.h"
#include "CopyBinaryRows.h"
#include "postgresql_tools.h"
#include "td/utils/misc.h"
#include "vm/cells/CellBuilder.h"

namespace {

std::string address_text(td::Slice wire) {
  const auto word = [](const unsigned char* p) {
    return (uint32_t{p[0]} << 24) | (uint32_t{p[1]} << 16) | (uint32_t{p[2]} << 8) | p[3];
  };
  CHECK(wire.size() >= 4);
  const auto tag = word(wire.ubegin());
  const auto bits = tag & 0xffff;
  vm::CellBuilder cell;
  if (tag == 0x80000000) {
    cell.store_long(0, 2);
  } else if ((tag >> 16) == 0x8002) {
    CHECK(wire.size() == 4 + (bits + 7) / 8);
    cell.store_long(1, 2).store_long(bits, 9).store_bits(wire.data() + 4, bits);
  } else if ((tag >> 16) == 0x8001) {
    CHECK(wire.size() == 8 + (bits + 7) / 8);
    cell.store_long(3, 2).store_long(0, 1).store_long(bits, 9)
        .store_bits(wire.data() + 4, 32 + bits);
  } else {
    CHECK(wire.size() == 36);
    td::Bits256 account;
    std::memcpy(account.data(), wire.data() + 4, 32);
    const block::StdAddress address(static_cast<int32_t>(tag), account);
    CopyBinaryRows rows;
    rows.write(address);
    CHECK(rows.take().chunks->at(1).substr(6, 36) == wire.str());
    const auto text = pqxx::to_string(address);
    CHECK(text == convert::to_raw_address(address));
    return text;
  }
  return convert::to_raw_address(vm::load_cell_slice_ref(cell.finalize())).move_as_ok();
}

}  // namespace

int main(int argc, char** argv) {
  CHECK(argc == 2);
  CopyBinaryRows fields;
  fields.write(true, false, std::string_view("a\0b", 3));
  CHECK(fields.take().chunks->at(1) == td::hex_decode("00030000000101000000010000000003610062ffff").move_as_ok());

  std::ifstream vectors(argv[1]);
  CHECK(vectors.is_open());
  std::string line;
  int checked = 0;
  while (std::getline(vectors, line)) {
    std::istringstream row(line);
    std::string type, input, expected, hex;
    std::getline(row, type, '|');
    std::getline(row, input, '|');
    std::getline(row, expected, '|');
    std::getline(row, hex);
    if (type == "tonaddr") {
      std::string canonical;
      try {
        auto bytes = pgton::address_bytes(input, &canonical);
        CHECK(expected != "-" && canonical == expected);
        CHECK(bytes == td::hex_decode(hex).move_as_ok());
      } catch (const std::runtime_error&) {
        CHECK(expected == "-");
        ++checked;
        continue;
      }
    }
    if (expected == "-") continue;
    const auto wire = td::hex_decode(hex).move_as_ok();
    std::string text;
    if (type == "tonaddr") {
      text = address_text(wire);
    } else if (type == "tonhash") {
      CHECK(wire.size() == 32);
      td::Bits256 hash;
      std::memcpy(hash.data(), wire.data(), 32);
      text = pqxx::to_string(hash);
      CopyBinaryRows rows;
      rows.write(hash);
      CHECK(rows.take().chunks->at(1).substr(6, 32) == wire);
    } else {
      CHECK(type == "tonbytes");
      text = td::base64_encode(wire);
      CopyBinaryRows rows;
      rows.write(std::string_view(wire));
      CHECK(rows.take().chunks->at(1).substr(6, wire.size()) == wire);
    }
    if (text != expected) {
      std::cerr << type << " expected " << expected << ", got " << text << '\n';
      return 1;
    }
    ++checked;
  }
  CHECK(checked > 0);
  std::cout << checked << " pgton writer vectors passed\n";
}
