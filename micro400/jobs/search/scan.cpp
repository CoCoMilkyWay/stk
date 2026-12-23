#include "model/research.hpp"
#include <set>

using namespace lab;
namespace {
constexpr float cuts[] = {1, 1.5, 2, 2.5, 3, 4, 5};
struct Grid {
  Summary stats[std::size(cuts)][3][2]{};
  Predict pred;
};

Grid evaluate(const Data &data, Score score, Range period, int end) {
  Grid grid;
  auto &p = grid.pred;
  for (int d = period.lo; d < period.hi; ++d) {
    auto &day = p.daily.emplace_back();
    int reached[3]{};
    for (int i = data.offsets[d]; i < data.offsets[d + 1]; ++i) {
      if (data.rows[i].m >= end)
        break;
      float x = score.eval(data, i);
      if (!std::isfinite(x))
        continue;
      const auto &s = data.rows[i];
      day.add(x, s.y[0].target);
      p.pooled.add(x, s.y[0].target);
      int side = x > 0 ? 1 : -1;
      // Per day, only the first crossing of each threshold consumes inventory.
      for (int tail : {0, side}) {
        int &k = reached[tail + 1];
        while (k < int(std::size(cuts)) && std::abs(x) >= cuts[k]) {
          grid.stats[k][tail + 1][0].add(trade(s, -side, x));
          grid.stats[k][tail + 1][1].add(trade(s, side, x));
          ++k;
        }
      }
    }
  }
  return grid;
}

struct Result {
  Rule rule;
  Summary train, val;
};
struct Batch {
  std::vector<Result> results;
  double ic{}, t{}, val_ic{}, val_t{}, best{};
};
Batch run(const Data &data, Score score, int end) {
  auto train = evaluate(data, score, {0, data.validation}, end);
  auto val = evaluate(data, score, {data.validation, data.test}, end);
  Batch batch;
  batch.ic = train.pred.pooled.ic();
  batch.t = train.pred.cluster_t();
  batch.val_ic = val.pred.pooled.ic();
  batch.val_t = val.pred.cluster_t();
  for (int k = 0; k < int(std::size(cuts)); ++k)
    for (int tail = -1; tail <= 1; ++tail)
      for (int dir : {0, 1}) {
        auto tr = train.stats[k][tail + 1][dir];
        auto va = val.stats[k][tail + 1][dir];
        if (tr.n >= 20)
          batch.best = std::max(batch.best, tr.t());
        batch.results.push_back({{score, cuts[k], tail, dir * 2 - 1}, tr, va});
      }
  return batch;
}

void report(std::ostream &out, Summary s) {
  out << ',' << s.n << ',' << s.avg(s.gross) << ',' << s.avg(s.net) << ',' << s.t() << ',' << s.avg(s.wins) << ','
      << s.worst << ',' << s.avg(s.stuck);
}
} // namespace

int main(int argc, char **argv) {
  assert(argc <= 2 && "scan [FIRST_MINUTES]");
  int end = argc == 1 ? M : std::stoi(argv[1]);
  assert(end > 0 && end <= M);
  std::string prefix = "results/";
  if (end != M)
    prefix += "open" + std::to_string(end) + "_";
  Data data(20251231);
  fs::create_directories("results");
  std::ofstream ic(prefix + "prediction.csv"), out(prefix + "grid.csv");
  ic << "score,train_ic,train_cluster_t,val_ic,val_cluster_t\n";
  out << "score,cut,tail,sign";
  for (std::string s : {"train", "val"})
    for (auto col : {"n", "gross", "net", "t", "win", "worst", "stuck"})
      out << ',' << s << '_' << col;
  out << '\n';
  std::vector<Score> scores;
  for (int a = 0; a < int(data.x.size()); ++a)
    scores.push_back({a});
  size_t count = 0;
  for (int pass = 0; pass < 2; ++pass) {
    std::vector<Batch> batches(scores.size());
#pragma omp parallel for schedule(dynamic)
    for (int j = 0; j < int(scores.size()); ++j)
      batches[j] = run(data, scores[j], end);
    for (int j = 0; j < int(scores.size()); ++j) {
      auto &b = batches[j];
      auto name = scores[j].name(data);
      ic << name << ',' << b.ic << ',' << b.t << ',' << b.val_ic << ',' << b.val_t << '\n';
      for (auto &r : b.results) {
        out << name << ',' << r.rule.threshold << ',' << r.rule.tail << ',' << r.rule.sign;
        report(out, r.train);
        report(out, r.val);
        out << '\n';
        ++count;
      }
    }
    if (pass)
      break;
    // Pair distinct families selected on discovery data, not on validation.
    std::set<int> selected;
    for (bool predict : {true, false}) {
      std::vector<int> order(scores.size());
      std::iota(order.begin(), order.end(), 0);
      auto rank = [&](int i) { return predict ? std::abs(batches[i].t) : batches[i].best; };
      std::ranges::stable_sort(order, std::greater<>(), rank);
      std::set<std::string> seen;
      for (int a : order) {
        if (seen.insert(data.keys[a].substr(0, data.keys[a].find('.'))).second)
          selected.insert(a);
        if (seen.size() == 22)
          break;
      }
    }
    scores.clear();
    for (int a : selected)
      for (int b : selected) {
        if (a < b)
          for (char op : {'+', '-', '*'})
            scores.push_back({a, b, op});
        if (a != b)
          for (char op : {'>', '<'})
            scores.push_back({a, b, op});
      }
  }
  ic.close();
  out.close();
  assert(ic.good() && out.good());
  std::cout << data.rows.size() << " minutes, " << data.keys.size() << " singles, " << scores.size() << " pairs, "
            << count << " rules\n";
}
