#include "lib/factor/expr/Dag.hpp"
#include <algorithm>
#include <map>

namespace factor::expr {

std::vector<int> Dag::subtree(int r) const {
  assert(r >= 0 && r < static_cast<int>(nodes.size()));
  std::vector<uint8_t> in(nodes.size(), 0);
  in[static_cast<size_t>(r)] = 1;
  for (int i = r; i >= 0; --i)
    if (in[static_cast<size_t>(i)])
      for (int a = 0; a < nodes[static_cast<size_t>(i)].n_in; ++a)
        in[static_cast<size_t>(nodes[static_cast<size_t>(i)].in[a])] = 1;
  std::vector<int> out;
  for (int i = 0; i <= r; ++i)
    if (in[static_cast<size_t>(i)])
      out.push_back(i);
  return out;
}

namespace {

struct DagBuilder {
  const expr::Expr &e;
  Dag &d;
  std::map<std::string, int> &memo;        // 子树规范串 → 节点下标 (build_forest 跨 Expr 共用)
  std::map<std::string, int> &feature_idx; // 特征 code → features 下标

  int visit(int ei) {
    const expr::Node &n = e.nodes[static_cast<size_t>(ei)];
    const std::string key = expr::to_str(e, ei);
    if (const auto it = memo.find(key); it != memo.end())
      return it->second;
    DagNode dn;
    if (n.op < 0) {
      auto fit = feature_idx.find(n.feature);
      if (fit == feature_idx.end()) {
        fit = feature_idx.emplace(n.feature, static_cast<int>(d.features.size())).first;
        d.features.push_back(n.feature);
      }
      dn.feature = fit->second;
    } else {
      dn.op = n.op;
      dn.p = n.p;
      dn.n_in = n.n_args;
      for (int a = 0; a < dn.n_in; ++a)
        dn.in[a] = visit(n.args[a]); // 先子后父 = 后序 (N 元回归的目标叶 = 末元, 普通输入平面)
      d.n_ops++;
    }
    const int id = static_cast<int>(d.nodes.size());
    d.nodes.push_back(dn);
    d.keys.push_back(key);
    memo.emplace(key, id);
    return id;
  }
};
// 逐点链融合 (文件头 fuse; plan 之前调). 组 = 一个未被并的逐点节点 r + 递归并进来的上游;
// 步数 > kFuseLen 或外部输入 > kFuseIn 的组整组不融
void fuse_pts(Dag &d) {
  const int N = static_cast<int>(d.nodes.size());
  std::vector<int> uses(static_cast<size_t>(N), 0), user(static_cast<size_t>(N), -1);
  for (int i = 0; i < N; ++i) {
    const DagNode &n = d.nodes[static_cast<size_t>(i)];
    for (int a = 0; a < n.n_in; ++a) {
      const int j = n.in[a];
      bool dup = false;
      for (int b = 0; b < a; ++b)
        dup = dup || n.in[b] == j;
      if (!dup)
        ++uses[static_cast<size_t>(j)], user[static_cast<size_t>(j)] = i;
    }
  }
  std::vector<uint8_t> root(static_cast<size_t>(N), 0), inl(static_cast<size_t>(N), 0);
  if (d.roots.empty())
    root[static_cast<size_t>(N - 1)] = 1;
  for (int r : d.roots)
    root[static_cast<size_t>(r)] = 1;
  for (int j = 0; j < N; ++j) {
    const int op = d.nodes[static_cast<size_t>(j)].op;
    inl[static_cast<size_t>(j)] = op >= 0 && pointwise(op) && !root[static_cast<size_t>(j)] && uses[static_cast<size_t>(j)] == 1 &&
                                  pointwise(d.nodes[static_cast<size_t>(user[static_cast<size_t>(j)])].op);
  }
  std::vector<DagNode> out;
  std::vector<std::string> keys;
  std::vector<int> remap(static_cast<size_t>(N), -1);
  int n_ops = 0;
  for (int r = 0; r < N; ++r) {
    if (inl[static_cast<size_t>(r)])
      continue;
    DagNode n = d.nodes[static_cast<size_t>(r)];
    bool group = false;
    for (int a = 0; n.op >= 0 && a < n.n_in; ++a)
      group = group || inl[static_cast<size_t>(n.in[a])];
    if (group) {
      DagNode f;
      f.op = n.op;
      std::map<int, int> code; // 节点 → 实参编码 (≥ 0 外部输入, < 0 ~步号)
      bool ok = true;
      const auto emit = [&](auto &self, int j) -> int {
        if (const auto it = code.find(j); it != code.end())
          return it->second;
        int c = 0;
        if (j != r && !inl[static_cast<size_t>(j)]) {
          ok = ok && f.n_in < kFuseIn;
          if (!ok)
            return 0;
          f.in[f.n_in] = j;
          c = f.n_in++;
        } else {
          const DagNode &m = d.nodes[static_cast<size_t>(j)];
          FuseStep s;
          s.op = m.op;
          s.p = m.p;
          for (int a = 0; a < m.n_in; ++a)
            s.arg[a] = self(self, m.in[a]);
          ok = ok && f.fu.n < kFuseLen;
          if (!ok)
            return 0;
          f.fu.s[f.fu.n] = s;
          c = ~f.fu.n++;
        }
        code.emplace(j, c);
        return c;
      };
      emit(emit, r);
      if (ok) {
        n = f;
      } else { // 超限: 沿并入边撤掉整组成员 (全部落平面); 成员下标 < r 已被跳过, 故整趟重排 (每次重排并入数严格减少)
        std::vector<int> stock{r};
        while (!stock.empty()) {
          const DagNode &m = d.nodes[static_cast<size_t>(stock.back())];
          stock.pop_back();
          for (int a = 0; m.op >= 0 && a < m.n_in; ++a)
            if (const int k = m.in[a]; inl[static_cast<size_t>(k)])
              inl[static_cast<size_t>(k)] = 0, stock.push_back(k);
        }
        out.clear(), keys.clear(), n_ops = 0;
        std::fill(remap.begin(), remap.end(), -1);
        r = -1;
        continue;
      }
    }
    for (int a = 0; a < n.n_in; ++a) {
      n.in[a] = remap[static_cast<size_t>(n.in[a])];
      assert(n.in[a] >= 0 && "输入必先于消费者落位");
    }
    remap[static_cast<size_t>(r)] = static_cast<int>(out.size());
    out.push_back(n);
    keys.push_back(d.keys[static_cast<size_t>(r)]);
    n_ops += n.op >= 0;
  }
  for (int &r : d.roots)
    r = remap[static_cast<size_t>(r)];
  d.nodes = std::move(out);
  d.keys = std::move(keys);
  d.n_ops = n_ops;
}

} // anonymous namespace

void plan(Dag &d, bool keep_roots) {
  const int N = static_cast<int>(d.nodes.size());
  std::vector<int> last_use(static_cast<size_t>(N), -1);
  for (int i = 0; i < N; ++i) {
    const DagNode &n = d.nodes[static_cast<size_t>(i)];
    if (n.op < 0)
      continue;
    for (int a = 0; a < n.n_in; ++a)
      last_use[static_cast<size_t>(n.in[a])] = i;
  }
  for (int r : d.roots) // 根自己消费自己 (调用方在该根执行完当下取走结果)
    last_use[static_cast<size_t>(r)] = std::max(last_use[static_cast<size_t>(r)], r);
  std::vector<int> free_slots;
  d.n_slots = 0;
  for (int i = 0; i < N; ++i) {
    DagNode &n = d.nodes[static_cast<size_t>(i)];
    if (n.op < 0) {
      n.slot = -1;
      continue;
    }
    if (free_slots.empty()) {
      n.slot = d.n_slots++;
    } else {
      n.slot = free_slots.back();
      free_slots.pop_back();
    }
    // 输入里以 i 为最后消费者的算子节点: 释放其槽 (同一节点被 i 引用多次只释放一次)
    for (int a = 0; a < n.n_in; ++a) {
      const int j = n.in[a];
      const DagNode &src = d.nodes[static_cast<size_t>(j)];
      if (src.op < 0 || last_use[static_cast<size_t>(j)] != i || (keep_roots && d.is_root(j)))
        continue;
      bool dup = false;
      for (int b = 0; b < a; ++b)
        dup = dup || n.in[b] == j;
      if (dup)
        continue;
      free_slots.push_back(src.slot);
    }
    // 森林的根且无后续消费者: 调用方消费完即回收 (keep_roots: 不回收, 根平面活到走完)
    if (!keep_roots && last_use[static_cast<size_t>(i)] == i && d.is_root(i))
      free_slots.push_back(n.slot);
  }
  // 单树 (roots 空) 的根槽不回收, 留给调用方取结果
}

Dag build(const expr::Expr &e, bool fuse) {
  assert(!e.nodes.empty() && !e.is_template() && "模板 (含自由参数) 不能评估");
  Dag d;
  std::map<std::string, int> memo, feature_idx;
  DagBuilder b{e, d, memo, feature_idx};
  b.visit(0);
  if (fuse)
    fuse_pts(d);
  plan(d);
  return d;
}

Dag build_forest(const std::vector<DagRoot> &es, bool keep_roots) {
  assert(!es.empty());
  Dag d;
  std::map<std::string, int> memo, feature_idx;
  for (const auto &[e, node] : es) {
    assert(static_cast<size_t>(node) < e.nodes.size() && !e.is_template());
    DagBuilder b{e, d, memo, feature_idx};
    d.roots.push_back(b.visit(node));
  }
  fuse_pts(d);
  plan(d, keep_roots);
  return d;
}

} // namespace factor::expr
