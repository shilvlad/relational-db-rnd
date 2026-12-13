// EXP-002: single-threaded MVCC representation comparison.
#include <algorithm>
#include <array>
#include <chrono>
#include <cstdint>
#include <deque>
#include <iostream>
#include <limits>
#include <iterator>
#include <sys/resource.h>
#include <random>
#include <stdexcept>
#include <string>
#include <vector>
using Clock=std::chrono::steady_clock;
using U=uint64_t;
using Sz=size_t;
void check(bool b,const char* msg){if(!b)throw std::runtime_error(msg);}
template<Sz N>using Row=std::array<U,N>;
template<Sz N>struct FullVersion{U ts;Row<N> value;};
struct UndoVersion{U ts;U old;Sz field;};

template<Sz N>class Full {
    std::vector<std::deque<FullVersion<N>>> rows;
    U retained=0,peak=0,appended=0,reclaimed=0;
public:
    explicit Full(Sz keys):rows(keys){
        for(auto& q:rows)q.push_back({0,{}});
        retained=keys*sizeof(FullVersion<N>);peak=retained;
    }
    void update(Sz k,Sz f,U value,U ts){
        auto v=rows[k].back().value;v[f]=value;
        rows[k].push_back({ts,v});retained+=sizeof(FullVersion<N>);
        appended+=sizeof(FullVersion<N>);peak=std::max(peak,retained);
    }
    Row<N> read(Sz k,U snapshot) const {
        const auto& q=rows[k];
        auto it=std::upper_bound(q.begin(),q.end(),snapshot,[](U ts,const auto& v){return ts<v.ts;});
        check(it!=q.begin(),"full snapshot reclaimed");
        return (--it)->value;
    }
    void gc(U horizon){
        for(auto& q:rows)while(q.size()>1&&q[1].ts<=horizon){
            q.pop_front();retained-=sizeof(FullVersion<N>);reclaimed++;
        }
    }
    U bytes()const{return retained;}
    U peak_bytes()const{return peak;}
    U append_bytes()const{return appended;}
    U gc_count()const{return reclaimed;}
};

template<Sz N>class Undo {
    struct Current{U ts=0;Row<N> value{};std::deque<UndoVersion> history;};
    std::vector<Current> rows;
    U retained=0,peak=0,appended=0,reclaimed=0;
public:
    explicit Undo(Sz keys):rows(keys){
        retained=keys*(sizeof(U)+sizeof(Row<N>));peak=retained;
    }
    void update(Sz k,Sz f,U value,U ts){
        auto& r=rows[k];r.history.push_back({ts,r.value[f],f});
        r.value[f]=value;r.ts=ts;retained+=sizeof(UndoVersion);
        appended+=sizeof(UndoVersion);peak=std::max(peak,retained);
    }
    Row<N> read(Sz k,U snapshot)const{
        const auto& r=rows[k];auto value=r.value;
        for(auto i=r.history.rbegin();i!=r.history.rend()&&i->ts>snapshot;++i)value[i->field]=i->old;
        return value;
    }
    void gc(U horizon){
        for(auto& r:rows)while(!r.history.empty()&&r.history.front().ts<=horizon){
            r.history.pop_front();retained-=sizeof(UndoVersion);reclaimed++;
        }
    }
    U bytes()const{return retained;}
    U peak_bytes()const{return peak;}
    U append_bytes()const{return appended;}
    U gc_count()const{return reclaimed;}
};

// Checkpoints are after-images. Choose the earliest checkpoint at or after the
// requested timestamp, then reverse only changes between it and the snapshot.
template<Sz N,bool Adaptive=false>class Hybrid {
    struct Current{U ts=0;Row<N> value{};Sz since=0,gap=0,quiet=0;std::deque<UndoVersion> history;std::deque<FullVersion<N>> checkpoints;};
    std::vector<Current> rows;
    Sz interval;
    U retained=0,peak=0,appended=0,reclaimed=0;
public:
    Hybrid(Sz keys,Sz gap):rows(keys),interval(gap){
        check(gap>0,"zero checkpoint interval");
        for(auto& r:rows)r.gap=gap;
        retained=keys*(sizeof(U)+sizeof(Row<N>));peak=retained;
    }
    U checkpoints_created=0,shrinks=0,grows=0,max_replay=0;
    void update(Sz k,Sz f,U value,U ts){
        auto& r=rows[k];
        if constexpr(Adaptive){
            if(++r.quiet>=128){
                const auto next=std::min(interval,r.gap*2);
                grows+=next!=r.gap;r.gap=next;r.quiet=0;
            }
        }
        r.history.push_back({ts,r.value[f],f});
        r.value[f]=value;r.ts=ts;
        retained+=sizeof(UndoVersion);appended+=sizeof(UndoVersion);
        if(++r.since>=r.gap){
            ++checkpoints_created;
            r.checkpoints.push_back({ts,r.value});
            retained+=sizeof(FullVersion<N>);appended+=sizeof(FullVersion<N>);r.since=0;
        }
        peak=std::max(peak,retained);
    }
    Row<N> read(Sz k,U snapshot){
        auto& r=rows[k];
        if(snapshot>=r.ts)return r.value;
        auto cp=std::lower_bound(r.checkpoints.begin(),r.checkpoints.end(),snapshot,[](const auto& v,U t){return v.ts<t;});
        const U base=cp==r.checkpoints.end()?r.ts:cp->ts;
        auto value=cp==r.checkpoints.end()?r.value:cp->value;
        auto it=std::upper_bound(r.history.begin(),r.history.end(),base,[](U t,const auto& v){return t<v.ts;});
        Sz steps=0;
        while(it!=r.history.begin()){
            auto prev=std::prev(it);
            if(prev->ts<=snapshot)break;
            value[prev->field]=prev->old;it=prev;++steps;
        }
        check(steps<=interval,"checkpoint replay bound exceeded");
        max_replay=std::max<U>(max_replay,steps);
        if constexpr(Adaptive){
            if(steps>16){
                const auto next=std::max<Sz>(8,r.gap/2);
                shrinks+=next!=r.gap;r.gap=next;r.quiet=0;
            }
        }
        return value;
    }
    void gc(U horizon){
        for(auto& r:rows){
            while(!r.history.empty()&&r.history.front().ts<=horizon){
                r.history.pop_front();retained-=sizeof(UndoVersion);++reclaimed;
            }
            // Reads at horizon can reconstruct from the next checkpoint or current.
            while(!r.checkpoints.empty()&&r.checkpoints.front().ts<=horizon){
                r.checkpoints.pop_front();retained-=sizeof(FullVersion<N>);++reclaimed;
            }
        }
    }
    U bytes()const{return retained;}
    U peak_bytes()const{return peak;}
    U append_bytes()const{return appended;}
    U gc_count()const{return reclaimed;}
};

template<Sz N>void correctness(){
    Full<N> f(3);Undo<N> u(3);Hybrid<N> h(3,3),h1(3,1),h128(3,128);Hybrid<N,true> a(3,128);
    std::vector<std::array<Row<N>,3>> oracle(1);
    auto step=[&](Sz k,Sz c,U v){
        oracle.push_back(oracle.back());oracle.back()[k][c]=v;
        U t=oracle.size()-1;f.update(k,c,v,t);u.update(k,c,v,t);h.update(k,c,v,t);h1.update(k,c,v,t);h128.update(k,c,v,t);a.update(k,c,v,t);
    };
    auto verify=[&](U lo){
        for(U t=lo;t<oracle.size();++t)for(Sz k=0;k<3;++k){
            check(f.read(k,t)==oracle[t][k],"full oracle mismatch");
            check(u.read(k,t)==oracle[t][k],"undo oracle mismatch");
            check(h.read(k,t)==oracle[t][k]&&h1.read(k,t)==oracle[t][k]&&h128.read(k,t)==oracle[t][k]&&a.read(k,t)==oracle[t][k],"hybrid oracle mismatch");
        }
    };
    step(0,0,1);step(1,1,7);step(0,0,2);step(0,N-1,4);
    verify(0);f.gc(1);u.gc(1);h.gc(1);h1.gc(1);h128.gc(1);a.gc(1);verify(1);
    step(2,2,9);step(0,0,0);verify(1);
    f.gc(4);u.gc(4);h.gc(4);h1.gc(4);h128.gc(4);a.gc(4);verify(4);
    f.gc(6);u.gc(6);h.gc(6);h1.gc(6);h128.gc(6);a.gc(6);verify(6);
    check(f.bytes()==3*sizeof(FullVersion<N>),"full retained after gc");
    check(u.bytes()==3*(sizeof(U)+sizeof(Row<N>)),"undo retained after gc");
    check(h.bytes()==u.bytes()&&h1.bytes()==u.bytes()&&h128.bytes()==u.bytes()&&a.bytes()==u.bytes(),"hybrid retained after gc");
    // Explicit policy transition, including reads of earlier wide intervals.
    Hybrid<N,true> policy(1,128);
    for(U t=1;t<=64;++t)policy.update(0,0,t,t);
    check(policy.read(0,1)[0]==1&&policy.shrinks>0,"adaptive shrink");
    for(U t=65;t<=1024;++t)policy.update(0,0,t,t);
    check(policy.grows>0&&policy.read(0,1)[0]==1&&policy.max_replay<=128,"adaptive growth / old interval");
    policy.gc(1024);
    check(policy.bytes()==sizeof(U)+sizeof(Row<N>),"adaptive final GC");
    // Random differential oracle with advancing safe horizon and repeated updates.
    std::mt19937_64 rng(42);
    U horizon=6;
    for(Sz i=0;i<256;++i){
        step(rng()%3,rng()%N,rng());
        if(i%13==0){horizon=std::max<U>(horizon,oracle.size()-1-std::min<Sz>(oracle.size()-1,7));f.gc(horizon);u.gc(horizon);h.gc(horizon);h1.gc(horizon);h128.gc(horizon);a.gc(horizon);}
        verify(horizon);
    }
}

struct Op{Sz key,field;U value;bool write,old;};
U percentile(std::vector<U>& v,Sz p){
    if(v.empty())return 0;
    std::sort(v.begin(),v.end());return v[(v.size()*p+999)/1000-1];
}
template<class E,Sz N>void run(E engine,Sz keys,Sz ops,Sz wr,Sz old_pct,Sz hold,Sz gc_every,Sz hot,Sz sample,U seed,Sz shift){
    std::mt19937_64 rng(seed);
    std::vector<Op> trace;trace.reserve(ops);
    for(Sz i=0;i<ops;++i){
        auto a=rng(),k=rng(),c=rng(),v=rng(),w=rng(),o=rng();
        trace.push_back({a%100<hot?(shift?(i/shift)%keys:0):Sz(k%keys),Sz(c%N),v,w%100<wr,o%100<old_pct});
    }
    U checksum=0,ts=0,snapshot=0,writes=0,reads=0,old_reads=0,gcs=0,gc_ns=0;
    std::vector<U> rlat,olat,wlat,gclat;
    rlat.reserve(ops/sample+1);olat.reserve(ops/sample+1);wlat.reserve(ops/sample+1);
    const auto start=Clock::now();
    for(Sz i=0;i<ops;++i){
        if(!hold||i%hold==0)snapshot=ts;
        const auto& op=trace[i];
        const bool take=i%sample==0;
        const auto t=take?Clock::now():Clock::time_point{};
        if(op.write){engine.update(op.key,op.field,op.value,++ts);++writes;}
        else{
            const auto v=engine.read(op.key,op.old?snapshot:ts);
            for(auto x:v)checksum=(checksum*1099511628211ULL)^x;
            ++reads;if(op.old)++old_reads;
        }
        if(take){
            auto d=std::chrono::duration_cast<std::chrono::nanoseconds>(Clock::now()-t).count();
            (op.write?wlat:op.old?olat:rlat).push_back(U(d));
        }
        if((i+1)%gc_every==0){
            auto g=Clock::now();engine.gc(hold?snapshot:ts);++gcs;
            auto gd=std::chrono::duration_cast<std::chrono::nanoseconds>(Clock::now()-g).count();
            gc_ns+=gd;gclat.push_back(gd);
        }
    }
    auto elapsed=std::chrono::duration<double>(Clock::now()-start).count();
    // Check latest state in checksum too, including write-only traces.
    for(Sz k=0;k<keys;++k)for(auto x:engine.read(k,ts))checksum=(checksum*1099511628211ULL)^x;
    U retained=engine.bytes(),peak=engine.peak_bytes(),appended=engine.append_bytes();
    engine.gc(ts);const U after=engine.bytes();
    const auto r99=percentile(rlat,990),o99=percentile(olat,990),w99=percentile(wlat,990);
    U cps=0,shrinks=0,grows=0,replay=0;
    if constexpr(requires {engine.checkpoints_created;}){
        cps=engine.checkpoints_created;shrinks=engine.shrinks;grows=engine.grows;replay=engine.max_replay;
    }
    const auto gc99=percentile(gclat,990);
    rusage usage{};check(getrusage(RUSAGE_SELF,&usage)==0,"getrusage");
    std::cout<<ops/elapsed<<','<<writes<<','<<reads<<','<<old_reads<<','<<r99<<','<<o99<<','<<w99<<','<<rlat.size()<<','<<olat.size()<<','<<wlat.size()<<','<<gcs<<','<<gc_ns<<','<<retained<<','<<peak<<','<<appended<<','<<after<<','<<engine.gc_count()<<','<<checksum<<','<<cps<<','<<shrinks<<','<<grows<<','<<replay<<','<<gc99<<','<<usage.ru_maxrss<<'\n';
}
template<Sz N>void dispatch(const std::string& mode,Sz keys,Sz ops,Sz wr,Sz old,Sz hold,Sz gc,Sz hot,Sz sample,U seed,Sz gap,Sz shift){
    if(mode=="full")run<Full<N>,N>(Full<N>(keys),keys,ops,wr,old,hold,gc,hot,sample,seed,shift);
    else if(mode=="undo")run<Undo<N>,N>(Undo<N>(keys),keys,ops,wr,old,hold,gc,hot,sample,seed,shift);
    else if(mode=="hybrid")run<Hybrid<N>,N>(Hybrid<N>(keys,gap),keys,ops,wr,old,hold,gc,hot,sample,seed,shift);
    else if(mode=="adaptive")run<Hybrid<N,true>,N>(Hybrid<N,true>(keys,gap),keys,ops,wr,old,hold,gc,hot,sample,seed,shift);
    else throw std::runtime_error("invalid mode");
}
int main(int argc,char** argv)try{
    if(argc==2&&std::string(argv[1])=="--self-test"){correctness<8>();correctness<32>();std::cout<<"PASS MVCC oracle, adaptive transitions, checkpoint replay bound, horizon and reclamation\n";return 0;}
    check(argc==14,"mode columns keys ops write_pct old_read_pct hold_ops gc_every hot_pct sample_every seed checkpoint_interval hot_shift_ops");
    Sz n=std::stoull(argv[2]),keys=std::stoull(argv[3]),ops=std::stoull(argv[4]),wr=std::stoull(argv[5]),old=std::stoull(argv[6]),hold=std::stoull(argv[7]),gc=std::stoull(argv[8]),hot=std::stoull(argv[9]),sample=std::stoull(argv[10]);U seed=std::stoull(argv[11]);Sz gap=std::stoull(argv[12]),shift=std::stoull(argv[13]);
    check(keys&&keys<=65536&&ops>=64&&ops<=2000000&&wr<=100&&old<=100&&gc&&hot<=100&&sample&&sample<=ops&&gap<=65536&&(std::string(argv[1])=="hybrid"?gap>0:std::string(argv[1])=="adaptive"?gap>=8:gap==0),"invalid args");
    if(n==8)dispatch<8>(argv[1],keys,ops,wr,old,hold,gc,hot,sample,seed,gap,shift);
    else if(n==32)dispatch<32>(argv[1],keys,ops,wr,old,hold,gc,hot,sample,seed,gap,shift);
    else throw std::runtime_error("columns must be 8 or 32");
    return 0;
}catch(const std::exception& e){std::cerr<<e.what()<<'\n';return 1;}
