#include "model.hpp"

using namespace lab;
namespace {
double hac_t(std::span<const double> daily) {
  double sum = std::accumulate(daily.begin(),daily.end(),0.);
  double mean = sum/daily.size(), var = 0;
  for (int lag = 0; lag <= 5; ++lag) {
    double weight = lag ? 2*(1-lag/6.) : 1;
    for (int i = lag; i < int(daily.size()); ++i)
      var += weight*(daily[i]-mean)*(daily[i-lag]-mean);
  }
  return var > 0 ? sum/std::sqrt(var) : 0;
}

struct Output {
  std::ofstream stats, trades;
  explicit Output(const fs::path &path) : stats(path/"summary.csv"), trades(path/"trades.csv") {
    stats << "strategy,year,days,signal_days,samples,ic,cluster_t,lag2_ic,trades,long,win,gross,fee,net,"
             "net40,lag2_net,hac_t,worst,drawdown,fill,blocked,net_stress,total_bp\n";
    trades << "strategy,date,signal,entry,exit,side,score,target,gross,fill,blocked,net,lag2_net\n";
  }

  template<class F>
  void run(const Data &data, const std::string &name, F value, float cut, int sign, int end, int tail = 0) {
    Rule rule{{0},cut,tail,sign};
    for (int lo = 0, hi; lo < int(data.days.size()); lo = hi) {
      int year = data.days[lo].date/10000;
      hi = lo+1;
      while (hi < int(data.days.size()) && data.days[hi].date/10000 == year) ++hi;
      Predict pred;
      Moment lag2;
      Summary result, delayed;
      int longs = 0, active = 0;
      std::vector<double> daily(hi-lo);
      double peak = 0, dd = 0;
      for (int d = lo; d < hi; ++d) {
        auto &moment = pred.daily.emplace_back();
        bool used = false;
        for (int i = data.offsets[d]; i < data.offsets[d+1]; ++i) {
          auto &s = data.rows[i];
          if (s.m >= end) break;
          float x = value(i);
          if (!std::isfinite(x)) continue;
          moment.add(x,s.y[0].target);
          pred.pooled.add(x,s.y[0].target);
          lag2.add(x,s.y[1].target);
          int side = rule.side(x);
          if (!side || used) continue;
          used = true;
          auto t = trade(s,side,x), slow = trade(s,side,x,2);
          result.add(t);
          delayed.add(slow);
          longs += side == 1;
          daily[d-lo] = t.net();
          peak = std::max(peak,result.net);
          dd = std::max(dd,peak-result.net);
          trades << name << ',' << s.date << ',' << hhmm(s.m) << ',' << hhmm(s.m+1) << ',' << hhmm(s.m+1+hold)
                 << ',' << side << ',' << x << ',' << t.target << ',' << t.gross << ',' << t.fill << ',' << t.stuck
                 << ',' << t.net() << ',' << slow.net() << '\n';
        }
        active += moment.n > 0;
      }
      auto &r = result;
      stats << name << ',' << year << ',' << hi-lo << ',' << active << ',' << pred.pooled.n << ',' << pred.pooled.ic()
            << ',' << pred.cluster_t() << ',' << lag2.ic() << ',' << r.n << ',' << longs << ',' << r.avg(r.wins)
            << ',' << r.avg(r.gross) << ',' << r.avg(30*r.fill) << ',' << r.avg(r.net) << ',' << r.avg(r.net-10*r.fill)
            << ',' << delayed.avg(delayed.net) << ',' << hac_t(daily) << ',' << r.worst << ',' << dd << ',' << r.avg(r.fill)
            << ',' << r.avg(r.stuck) << ',' << r.avg(r.net-1000*r.stuck) << ',' << r.net << '\n';
    }
  }
};
}

int main(int argc,char **argv) {
  assert((argc == 2 || argc == 7) && "report LAST [SCORE CUT TAIL SIGN FIRST_MINUTES]");
  int last = std::stoi(argv[1]);
  Data data(last);
  assert(data.days.back().date == last);
  fs::path dir = fs::path("results") / ((argc == 2 ? "report_" : "custom_")+std::to_string(last));
  fs::create_directories(dir);
  Output out(dir);
  auto check = [&](std::string name, float cut, int tail, int sign, int end) {
    assert(cut > 0 && std::abs(tail) <= 1 && std::abs(sign) == 1 && end > 0 && end <= M);
    Score score = parse(data,name);
    out.run(data,name,[&](int i) {return score.eval(data,i);},cut,sign,end,tail);
  };
  if (argc == 7) {
    check(argv[2],std::stof(argv[3]),std::stoi(argv[4]),std::stoi(argv[5]),std::stoi(argv[6]));
  } else {
    for (auto key : {"basket_cap.ma1","basket_turn.ma1","basket_qty.ma1","depth_cap.ma1","depth_turn.ma1","same_stock_qty.ma1","ret.ma15","flow.ma15"})
      check(key,2,0,1,M);
    check("imb1.diff5",2,0,-1,M);
    check("bid_turn.ma5-flow.diff5",4,0,-1,M);
    check("thin_bid.diff5*vacuum.ma1",5,0,1,15);
    for (std::string name : {"price","book","joint"}) {
      auto pred = forecast(data,name!="book",name!="price");
      for (int cut : {15,30,45})
        out.run(data,name+std::to_string(cut),[&](int i) { return pred[i]; },cut,1,M);
    }
  }
  out.stats.close();
  out.trades.close();
  assert(out.stats.good() && out.trades.good());
  std::cout << dir << '\n';
}
