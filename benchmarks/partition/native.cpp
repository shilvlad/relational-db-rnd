// Replays a held-out trace with identical durable operations in each layout.
#include "rdb/engine.hpp"
#include <algorithm>
#include <atomic>
#include <barrier>
#include <chrono>
#include <fstream>
#include <iostream>
#include <stdexcept>
#include <thread>
#include <vector>
using U=uint64_t;
using Clock=std::chrono::steady_clock;
void check(bool v,const char* m){if(!v)throw std::runtime_error(m);}
U ns(){return std::chrono::duration_cast<std::chrono::nanoseconds>(Clock::now().time_since_epoch()).count();}
std::string key(size_t i){return "k:"+std::to_string(100000+i);}
struct Op{size_t pair;bool write;};
struct Sample{U elapsed;bool write,ok;};
U p99(std::vector<U> v){if(v.empty())return 0;std::sort(v.begin(),v.end());return v[(v.size()*99+99)/100-1];}
int main(int argc,char** argv)try{
    check(argc==12||argc==13,"directory trace cuts shards pairs clients ops span limit gc hold [heap|concat]");
    size_t shards=std::stoull(argv[4]),pairs=std::stoull(argv[5]),clients=std::stoull(argv[6]),ops=std::stoull(argv[7]),span=std::stoull(argv[8]),limit=std::stoull(argv[9]);
    std::string gc=argv[10],hold=argv[11];
    check(shards>=1&&shards<=64&&pairs>=16&&pairs<=16000&&clients>=1&&clients<=64&&ops>=16&&ops<=100000&&limit>=1&&limit<=1024&&span>=limit&&span<=pairs,"bounds");
    check((gc=="full"||gc=="dirty"||gc=="budget")&&(hold=="0"||hold=="1"),"GC/hold");
    rdb::Options opts{16,0,256,shards,rdb::RangeMerge::heap};
    if(argc==13){std::string mode=argv[12];check(mode=="heap"||mode=="concat","merge");if(mode=="concat")opts.range_merge=rdb::RangeMerge::concat;}
    opts.dirty_gc=gc!="full";opts.gc_budget=gc=="budget"?8:0;
    std::ifstream plan(argv[3]);check(bool(plan),"cuts open");size_t cut=0,previous=0;
    while(plan>>cut){check(cut>previous&&cut<pairs,"cut order");opts.split_keys.push_back(key(2*cut));previous=cut;}
    check(plan.eof()&&(opts.split_keys.empty()||opts.split_keys.size()+1==shards),"cut format");
    std::ifstream input(argv[2]);check(bool(input),"trace open");
    std::vector<std::vector<Op>> traces(clients);U digest=14695981039346656037ULL;
    size_t c,i,p,w;
    while(input>>c>>i>>p>>w){check(c<clients&&i==traces[c].size()&&i<ops&&p<pairs&&w<=1,"trace row");traces[c].push_back({p,bool(w)});for(U x:{U(c),U(i),U(p),U(w)}){digest^=x;digest*=1099511628211ULL;}}
    check(input.eof(),"trace format");for(auto& t:traces)check(t.size()==ops,"trace length");
    std::vector<std::vector<Sample>> samples(clients);std::vector<std::vector<U>> delta(clients,std::vector<U>(pairs));
    U elapsed=0,visits=0,removed=0,gc_ns=0,pending=0,wal=0,syncs=0;
    {
        rdb::Engine e(argv[1],opts);
        for(size_t start=0;start<pairs;start+=128){auto t=e.begin();for(size_t p0=start;p0<std::min(pairs,start+128);++p0){t.write(key(2*p0),0);t.write(key(2*p0+1),0);}check(t.commit().ok,"seed");}
        auto run=[&]{
            auto before=e.metrics();auto g0=e.diagnostics();std::atomic<bool> bad=false;U start=0;
            std::barrier gate(static_cast<std::ptrdiff_t>(clients),[&]() noexcept{start=ns();});
            std::vector<std::thread> threads;
            for(size_t id=0;id<clients;++id){samples[id].reserve(ops);threads.emplace_back([&,id]{
                gate.arrive_and_wait();
                try{
                    size_t ordinal=0;
                    for(auto op:traces[id]){
                        U begin=ns();auto t=e.begin();auto a=t.read(key(2*op.pair)),b=t.read(key(2*op.pair+1));check(a&&b&&a==b,"point snapshot");
                        if(op.write){t.write(key(2*op.pair),*a+1);t.write(key(2*op.pair+1),*b+1);}
                        else{
                            size_t end=std::min(pairs,op.pair+span);bool rev=ordinal%2;
                            auto rows=t.range_blob(key(2*op.pair),key(2*end),rev,2*limit);
                            check(rows.size()==2*std::min(limit,end-op.pair),"range count");
                            for(size_t j=0;j<rows.size();j+=2){size_t k=rev?2*end-1-j:2*op.pair+j;check(rows[j].first==key(k)&&rows[j+1].first==key(rev?k-1:k+1)&&rows[j].second==rows[j+1].second,"range snapshot");}
                        }
                        auto ok=t.commit().ok;check(op.write||ok,"read abort");if(ok&&op.write)++delta[id][op.pair];samples[id].push_back({ns()-begin,op.write,ok});++ordinal;
                    }
                }catch(...){bad=true;}
            });}
            for(auto& t:threads)t.join();
            elapsed=ns()-start;check(!bad,"worker invariant");
            auto after=e.metrics();auto g1=e.diagnostics();wal=after.wal_bytes-before.wal_bytes;syncs=after.wal_syncs-before.wal_syncs;visits=g1.gc_visits-g0.gc_visits;removed=g1.gc_removed-g0.gc_removed;gc_ns=g1.gc_ns-g0.gc_ns;pending=g1.gc_pending;
        };
        if(hold=="1"){
            auto old=e.begin();run();auto all=old.scan("k:");check(all.size()==2*pairs,"pinned count");for(auto& [k,v]:all){(void)k;check(v==0,"pinned history");}
        }else run();
        auto t=e.begin();for(size_t p0=0;p0<pairs;++p0){U expected=0;for(auto& d:delta)expected+=d[p0];check(t.read(key(2*p0))==static_cast<rdb::Value>(expected)&&t.read(key(2*p0+1))==static_cast<rdb::Value>(expected),"final delta");}
    }
    {rdb::Engine e(argv[1]);auto t=e.begin();for(size_t p0=0;p0<pairs;++p0){U expected=0;for(auto& d:delta)expected+=d[p0];check(t.read(key(2*p0))==static_cast<rdb::Value>(expected)&&t.read(key(2*p0+1))==static_cast<rdb::Value>(expected),"reopen delta");}}
    U committed=0,aborted=0,writes=0;std::vector<U> lat,read_lat,write_lat;
    for(auto& group:samples){check(group.size()==ops,"sample count");for(auto x:group){committed+=x.ok;aborted+=!x.ok;writes+=x.ok&&x.write;lat.push_back(x.elapsed);(x.write?write_lat:read_lat).push_back(x.elapsed);}}
    check(syncs<=writes&&(!writes||syncs),"WAL sync count");
    std::cout<<committed<<','<<aborted<<','<<writes<<','<<elapsed<<','<<p99(lat)<<','<<p99(read_lat)<<','<<p99(write_lat)<<','<<visits<<','<<removed<<','<<gc_ns<<','<<pending<<','<<wal<<','<<syncs<<','<<digest<<'\n';return 0;
}catch(const std::exception& e){std::cerr<<"FAIL "<<e.what()<<'\n';return 1;}
