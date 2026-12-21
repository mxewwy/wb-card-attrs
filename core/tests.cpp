#include <iostream>
#include <stdexcept>

#include "store.hpp"
using namespace wb;
static void check(bool passed, const char* what) {
  if (!passed) throw std::runtime_error(what);
}
static pb::Key key(const char* n, pb::KeyType t, pb::Encoding e) {
  pb::Key k;
  k.set_name(n);
  k.set_type(t);
  k.set_encoding(e);
  return k;
}
static pb::Row row(Id a, Id v) {
  pb::Row r;
  r.set_article(a);
  r.set_version(v);
  r.set_updated_at_unix_nano(1741000000000000001);
  for (int i = 0; i < 4; i++)
    r.add_cells()->set_status(pb::CELL_STATUS_PRESENT);
  r.mutable_cells(0)->set_str_value("Россия");
  r.mutable_cells(1)->set_int_value(0);
  r.mutable_cells(2)->set_float_value(18.4);
  r.mutable_cells(3)->set_str_value("");
  return r;
}
int main() try {
  Keys keys{key("country", pb::KEY_TYPE_STRING, pb::ENCODING_DICT),
            key("items_in_pack", pb::KEY_TYPE_INT, pb::ENCODING_NUM),
            key("weight_kg", pb::KEY_TYPE_FLOAT, pb::ENCODING_NUM),
            key("certificate_code", pb::KEY_TYPE_STRING, pb::ENCODING_SPARSE)};
  Builder b(keys);
  for (Id a = 1; a <= 1000; ++a) {
    auto r = row(a, 1);
    if (a % 10) r.mutable_cells(3)->set_status(pb::CELL_STATUS_ABSENT);
    check(b.insert(r), "first versions must be accepted");
  }
  check(!b.insert(row(7, 1)), "duplicate at stream tail");
  check(b.insert(row(7, 3)), "forward version jump");
  check(!b.insert(row(7, 2)), "stale at stream tail");
  auto unknown = row(9, 2);
  unknown.mutable_cells(0)->set_status(pb::CELL_STATUS_UNPARSED);
  check(b.insert(unknown), "updated");
  auto dead = row(10, 4);
  dead.set_deleted(true);
  dead.clear_cells();
  check(b.insert(dead), "tombstone");
  check(!b.insert(row(10, 3)), "tombstone retains version");
  auto t = b.finish();
  check(t->live == 999 && t->articles.size() == 1000,
        "visible versus physical rows");
  check(t->find(0) == missing && t->find(1001) == missing, "missing");
  check(t->row(t->find(7)).cells(2).float_value() == 18.4,
        "no float narrowing");
  auto p = t->find(7);
  check(t->versions[p] == 3 && t->cols[0].cell(p).str_value() == "Россия",
        "dict UTF-8");
  check(t->cols[1].cell(p).status() == pb::CELL_STATUS_PRESENT &&
            t->cols[1].cell(p).int_value() == 0,
        "present numeric zero");
  check(t->cols[3].cell(p).status() == pb::CELL_STATUS_PRESENT &&
            t->cols[3].cell(p).str_value().empty(),
        "present empty string");
  check(t->cols[0].cell(t->find(9)).status() == pb::CELL_STATUS_UNPARSED,
        "unparsed");
  check(t->cols[3].cell(t->find(11)).status() == pb::CELL_STATUS_ABSENT,
        "absent");
  std::size_t footprint = bytes(t->articles) + bytes(t->versions) +
                          bytes(t->times) + bytes(t->deleted.data);
  for (const auto& c : t->cols)
    footprint += c.size_bytes() + bytes(c.status.data);
  check(footprint <= 64 * t->articles.size(), "physical column storage budget");
  Delta d;
  d.emplace(10, row(10, 5));
  d.emplace(1002, row(1002, 1));
  Id previous = 0;
  unsigned visited = 0;
  merged(*t, d, [&](const pb::Row& r) {
    check(r.article() > previous, "monotone merged articles");
    previous = r.article();
    if (r.article() == 10) {
      check(!r.deleted() && r.version() == 5, "overlay wins");
    }
    ++visited;
  });
  check(visited == 1001, "merged size");
  bool refused = false;
  try {
    Builder bad(keys);
    auto r = row(1, 1);
    r.clear_cells();
    bad.insert(r);
  } catch (const std::invalid_argument&) {
    refused = true;
  }
  check(refused, "reject malformed input");
  std::cout << "core unit tests passed; synthetic fixture: "
            << static_cast<double>(footprint) / 1000
            << " column bytes/physical row\n";
} catch (const std::exception& e) {
  std::cerr << e.what() << '\n';
  return 1;
}
