// EXP-002: single-threaded MVCC representation comparison.
#include <algorithm>
#include <array>
#include <chrono>
#include <cstdint>
#include <deque>
#include <iostream>
#include <limits>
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

template<Sz N>void correctness(){
    Full<N> f(3);Undo<N> u(3);
    std::vector<std::array<Row<N>,3>> oracle(1);
    auto step=[&](Sz k,Sz c,U v){
        oracle.push_back(oracle.back());oracle.back()[k][c]=v;
        U t=oracle.size()-1;f.update(k,c,v,t);u.update(k,c,v,t);
    };
    auto verify=[&](U lo){
        for(U t=lo;t<oracle.size();++t)for(Sz k=0;k<3;++k){
            check(f.read(k,t)==oracle[t][k],"full oracle mismatch");
            check(u.read(k,t)==oracle[t][k],"undo oracle mismatch");
        }
    };
    step(0,0,1);step(1,1,7);step(0,0,2);step(0,N-1,4);
    verify(0);f.gc(1);u.gc(1);verify(1);
    step(2,2,9);step(0,0,0);verify(1);
    f.gc(4);u.gc(4);verify(4);
    f.gc(6);u.gc(6);verify(6);
    check(f.bytes()==3*sizeof(FullVersion<N>),"full retained after gc");
    check(u.bytes()==3*(sizeof(U)+sizeof(Row<N>)),"undo retained after gc");
    // Random differential oracle with advancing safe horizon and repeated updates.
    std::mt19937_64 rng(42);
    U horizon=6;
    for(Sz i=0;i<256;++i){
        step(rng()%3,rng()%N,rng());
        if(i%13==0){horizon=std::max<U>(horizon,oracle.size()-1-std::min<Sz>(oracle.size()-1,7));f.gc(horizon);u.gc(horizon);}
        verify(horizon);
    }
}

struct Op{Sz key,field;U value;bool write,old;};
U percentile(std::vector<U>& v,Sz p){
    if(v.empty())return 0;
    std::sort(v.begin(),v.end());return v[(v.size()*p+999)/1000-1];
}
template<class E,Sz N>void run(Sz keys,Sz ops,Sz wr,Sz old_pct,Sz hold,Sz gc_every,Sz hot,Sz sample,U seed){
    E engine(keys);
    std::mt19937_64 rng(seed);
    std::vector<Op> trace;trace.reserve(ops);
    for(Sz i=0;i<ops;++i){
        auto a=rng(),k=rng(),c=rng(),v=rng(),w=rng(),o=rng();
        trace.push_back({a%100<hot?0:Sz(k%keys),Sz(c%N),v,w%100<wr,o%100<old_pct});
    }
    U checksum=0,ts=0,snapshot=0,writes=0,reads=0,old_reads=0,gcs=0,gc_ns=0;
    std::vector<U> rlat,olat,wlat;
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
            gc_ns+=std::chrono::duration_cast<std::chrono::nanoseconds>(Clock::now()-g).count();
        }
    }
    auto elapsed=std::chrono::duration<double>(Clock::now()-start).count();
    // Check latest state in checksum too, including write-only traces.
    for(Sz k=0;k<keys;++k)for(auto x:engine.read(k,ts))checksum=(checksum*1099511628211ULL)^x;
    U retained=engine.bytes(),peak=engine.peak_bytes(),appended=engine.append_bytes();
    engine.gc(ts);const U after=engine.bytes();
    const auto r99=percentile(rlat,990),o99=percentile(olat,990),w99=percentile(wlat,990);
    std::cout<<ops/elapsed<<','<<writes<<','<<reads<<','<<old_reads<<','<<r99<<','<<o99<<','<<w99<<','<<rlat.size()<<','<<olat.size()<<','<<wlat.size()<<','<<gcs<<','<<gc_ns<<','<<retained<<','<<peak<<','<<appended<<','<<after<<','<<engine.gc_count()<<','<<checksum<<'\n';
}
template<Sz N>void dispatch(const std::string& mode,Sz keys,Sz ops,Sz wr,Sz old,Sz hold,Sz gc,Sz hot,Sz sample,U seed){
    if(mode=="full")run<Full<N>,N>(keys,ops,wr,old,hold,gc,hot,sample,seed);
    else if(mode=="undo")run<Undo<N>,N>(keys,ops,wr,old,hold,gc,hot,sample,seed);
    else throw std::runtime_error("invalid mode");
}
int main(int argc,char** argv)try{
    if(argc==2&&std::string(argv[1])=="--self-test"){correctness<8>();correctness<32>();std::cout<<"PASS MVCC oracle, horizon, repeated updates and reclamation\n";return 0;}
    check(argc==12,"mode columns keys ops write_pct old_read_pct hold_ops gc_every hot_pct sample_every seed");
    Sz n=std::stoull(argv[2]),keys=std::stoull(argv[3]),ops=std::stoull(argv[4]),wr=std::stoull(argv[5]),old=std::stoull(argv[6]),hold=std::stoull(argv[7]),gc=std::stoull(argv[8]),hot=std::stoull(argv[9]),sample=std::stoull(argv[10]);U seed=std::stoull(argv[11]);
    check(keys&&keys<=65536&&ops>=64&&ops<=2000000&&wr<=100&&old<=100&&gc&&hot<=100&&sample&&sample<=ops,"invalid args");
    if(n==8)dispatch<8>(argv[1],keys,ops,wr,old,hold,gc,hot,sample,seed);
    else if(n==32)dispatch<32>(argv[1],keys,ops,wr,old,hold,gc,hot,sample,seed);
    else throw std::runtime_error("columns must be 8 or 32");
    return 0;
}catch(const std::exception& e){std::cerr<<e.what()<<'\n';return 1;}
