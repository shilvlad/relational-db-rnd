// Compare the same durable engine with one or several in-memory map shards.
#include "rdb/engine.hpp"
#include <algorithm>
#include <atomic>
#include <barrier>
#include <chrono>
#include <iostream>
#include <random>
#include <stdexcept>
#include <thread>
#include <vector>
#include <pthread.h>
#include <sched.h>
using U=uint64_t;
using Clock=std::chrono::steady_clock;
void check(bool v,const char* m){if(!v)throw std::runtime_error(m);}
U ns(){return std::chrono::duration_cast<std::chrono::nanoseconds>(Clock::now().time_since_epoch()).count();}
std::string key(size_t i){return "k:"+std::to_string(100000+i);}
struct Op{size_t pair;bool write;};
struct Sample{U elapsed;bool write,ok;};
int main(int argc,char** argv)try{
    check(argc==9||argc==12,"directory shards clients pairs ops write_pct range_pct seed [merge limit span_pairs]");
    size_t shards=std::stoull(argv[2]),clients=std::stoull(argv[3]),pairs=std::stoull(argv[4]),ops=std::stoull(argv[5]),wr=std::stoull(argv[6]),range=std::stoull(argv[7]);U seed=std::stoull(argv[8]);
    check(shards>=1&&shards<=64&&clients>=1&&clients<=64&&pairs>=16&&pairs<=16000&&ops>=16&&ops<=100000&&wr<=100&&range<=100,"bounds");
    rdb::RangeMerge merge=rdb::RangeMerge::bounded;
    size_t limit=16,span=8;
    if(argc==12){
        std::string mode=argv[9];check(mode=="heap"||mode=="bounded","merge");
        if(mode=="heap")merge=rdb::RangeMerge::heap;
        limit=std::stoull(argv[10]);span=std::stoull(argv[11]);
        check(limit>=2&&limit<=2048&&limit%2==0&&span>=limit/2&&span<=pairs,"range bounds");
    }
    std::vector<std::vector<Op>> traces(clients);std::vector<std::vector<Sample>> samples(clients);
    std::vector<std::vector<U>> delta(clients,std::vector<U>(pairs));U digest=14695981039346656037ULL;
    for(size_t c=0;c<clients;++c){std::mt19937_64 rng(seed+c);for(size_t i=0;i<ops;++i){Op op{rng()%pairs,rng()%100<wr};traces[c].push_back(op);digest^=op.pair;digest*=1099511628211ULL;digest^=op.write;digest*=1099511628211ULL;}samples[c].reserve(ops);}
    U elapsed=0,wal=0,syncs=0;
    {
        rdb::Engine e(argv[1],{16,0,256,shards,merge});
        for(size_t start=0;start<pairs;start+=128){auto t=e.begin();for(size_t p=start;p<std::min(pairs,start+128);++p){t.write(key(2*p),0);t.write(key(2*p+1),0);}check(t.commit().ok,"fixture");}
        auto before=e.metrics();
        std::atomic<bool> bad=false;U start=0;
        std::barrier gate(static_cast<std::ptrdiff_t>(clients),[&]() noexcept{start=ns();});
        std::vector<std::thread> threads;
        for(size_t c=0;c<clients;++c)threads.emplace_back([&,c]{
            gate.arrive_and_wait();
            try{
                size_t ordinal=0;
                for(auto op:traces[c]){
                    U begin=ns();auto t=e.begin();
                    auto a=t.read(key(2*op.pair)),b=t.read(key(2*op.pair+1));
                    check(a&&b&&a==b,"pair snapshot");
                    if(!op.write&&ordinal%100<range){
                        auto end=std::min(pairs,op.pair+span);
                        bool reverse=argc==12&&ordinal%2;
                        auto rows=t.range_blob(key(2*op.pair),key(2*end),reverse,limit);
                        check(rows.size()==std::min(limit,2*(end-op.pair)),"range count");
                        for(size_t j=0;j<rows.size();j+=2){
                            size_t a=reverse?2*end-1-j:2*op.pair+j;
                            size_t b=reverse?a-1:a+1;
                            check(rows[j].first==key(a)&&rows[j+1].first==key(b)&&rows[j].second==rows[j+1].second,"range snapshot");
                        }
                    }
                    if(op.write){t.write(key(2*op.pair),*a+1);t.write(key(2*op.pair+1),*b+1);}
                    bool ok=t.commit().ok;if(!op.write)check(ok,"read abort");
                    if(ok&&op.write)++delta[c][op.pair];
                    samples[c].push_back({ns()-begin,op.write,ok});++ordinal;
                }
            }catch(...){bad=true;}
        });
        for(auto& t:threads)t.join();
        elapsed=ns()-start;check(!bad,"worker oracle");
        auto after=e.metrics();wal=after.wal_bytes-before.wal_bytes;syncs=after.wal_syncs-before.wal_syncs;
        auto t=e.begin();for(size_t p=0;p<pairs;++p){U expected=0;for(auto& d:delta)expected+=d[p];check(t.read(key(2*p))==static_cast<rdb::Value>(expected)&&t.read(key(2*p+1))==static_cast<rdb::Value>(expected),"final delta");}
    }
    {rdb::Engine e(argv[1],{16,0,256,shards==1?8:1});auto t=e.begin();for(size_t p=0;p<pairs;++p){U expected=0;for(auto& d:delta)expected+=d[p];check(t.read(key(2*p))==static_cast<rdb::Value>(expected)&&t.read(key(2*p+1))==static_cast<rdb::Value>(expected),"reopen delta");}}
    U committed=0,aborted=0,writes=0;std::vector<U> lat;
    for(auto& s:samples){check(s.size()==ops,"sample count");for(auto x:s){committed+=x.ok;aborted+=!x.ok;writes+=x.ok&&x.write;lat.push_back(x.elapsed);}}
    std::sort(lat.begin(),lat.end());check(syncs<=writes&&(!writes||syncs),"WAL sync count");
    std::cout<<committed<<','<<aborted<<','<<writes<<','<<elapsed<<','<<lat[(lat.size()*99+99)/100-1]<<','<<wal<<','<<syncs<<','<<digest<<'\n';
    return 0;
}catch(const std::exception& e){std::cerr<<"FAIL "<<e.what()<<'\n';return 1;}
