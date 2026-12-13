// Concurrent MVCC research baseline: snapshot isolation, sharded latches,
// contiguous timestamp frontier, admission policies and concurrent GC. No durability.
#include <algorithm>
#include <array>
#include <atomic>
#include <barrier>
#include <chrono>
#include <cstdint>
#include <deque>
#include <condition_variable>
#include <iostream>
#include <iterator>
#include <map>
#include <memory>
#include <mutex>
#include <random>
#include <shared_mutex>
#include <stdexcept>
#include <string>
#include <thread>
#include <vector>
#include <utility>
#include <sys/resource.h>
using U=uint64_t;
using Sz=size_t;
using Clock=std::chrono::steady_clock;
constexpr U initial=1000000000;
void check(bool v,const char* msg){if(!v)throw std::runtime_error(msg);}
U ns(){return std::chrono::duration_cast<std::chrono::nanoseconds>(Clock::now().time_since_epoch()).count();}
U pct(std::vector<U> v,Sz p){if(v.empty())return 0;std::sort(v.begin(),v.end());return v[(v.size()*p+999)/1000-1];}
using Row=std::array<U,32>;
struct Version{U ts;Row row;};
struct Delta{U ts,old;};
Row initial_row(Sz key){Row r{};r[0]=initial;for(Sz i=1;i<r.size();++i)r[i]=key*131+i;return r;}
template<bool Hybrid>struct Cell;
template<>struct Cell<false>{
    std::deque<Version> versions;
    explicit Cell(Sz key):versions{{0,initial_row(key)}}{}
    U latest()const{return versions.back().ts;}
    Row read(U ts)const{
        auto i=std::upper_bound(versions.begin(),versions.end(),ts,[](U t,const Version& v){return t<v.ts;});
        check(i!=versions.begin(),"full read reclaimed");return std::prev(i)->row;
    }
    U write(U ts,U value){auto r=versions.back().row;r[0]=value;versions.push_back({ts,r});return sizeof(Version);}
    U gc(U h){U bytes=0;while(versions.size()>1&&versions[1].ts<=h){versions.pop_front();bytes+=sizeof(Version);}return bytes;}
};
template<>struct Cell<true>{
    Version current;
    Sz since=0;
    std::deque<Delta> history;
    std::deque<Version> checkpoints;
    explicit Cell(Sz key):current{0,initial_row(key)}{}
    U latest()const{return current.ts;}
    Row read(U ts)const{
        if(ts>=current.ts)return current.row;
        auto cp=std::lower_bound(checkpoints.begin(),checkpoints.end(),ts,[](const Version& v,U t){return v.ts<t;});
        auto base=cp==checkpoints.end()?current:*cp;
        auto i=std::upper_bound(history.begin(),history.end(),base.ts,[](U t,const Delta& d){return t<d.ts;});
        Sz steps=0;
        while(i!=history.begin()){
            auto d=std::prev(i);if(d->ts<=ts)break;
            base.row[0]=d->old;i=d;++steps;
        }
        check(steps<=32,"hybrid replay bound");return base.row;
    }
    U write(U ts,U value){
        history.push_back({ts,current.row[0]});current.ts=ts;current.row[0]=value;
        U bytes=sizeof(Delta);
        if(++since==32){checkpoints.push_back(current);since=0;bytes+=sizeof(Version);}
        return bytes;
    }
    U gc(U h){
        U bytes=0;
        while(!history.empty()&&history.front().ts<=h){history.pop_front();bytes+=sizeof(Delta);}
        while(!checkpoints.empty()&&checkpoints.front().ts<=h){checkpoints.pop_front();bytes+=sizeof(Version);}
        return bytes;
    }
};
template<bool Hybrid>class Engine{
    struct Shard{mutable std::shared_mutex latch;std::vector<Cell<Hybrid>> rows;};
    std::vector<std::unique_ptr<Shard>> shards;
    Sz keys;
    mutable std::mutex publication;
    U published=0;
    std::deque<bool> pending;
    U pending_peak=0,out_of_order=0;
    std::condition_variable visible;
    const bool frontier;
    // Hooks used only by the deterministic publication-gap test.
    std::atomic<bool>* pause_first=nullptr;
    std::atomic<bool>* first_reserved=nullptr;
    std::atomic<bool>* second_installed=nullptr;
    U reserve_locked(){
        pending.push_back(false);pending_peak=std::max<U>(pending_peak,pending.size());return published+pending.size();
    }
    void complete_locked(U ts){
        check(ts>published&&ts-published<=pending.size(),"invalid publication ticket");
        out_of_order+=ts!=published+1;
        pending[ts-published-1]=true;
        while(!pending.empty()&&pending.front()){pending.pop_front();++published;}
        visible.notify_all();
    }
    std::map<U,Sz> active;
    std::atomic<U> retained,peak;
    Shard& shard(Sz k)const{return *shards[k%shards.size()];}
    Cell<Hybrid>& cell(Sz k)const{return shard(k).rows[k/shards.size()];}
    void add(U n){U v=retained.fetch_add(n)+n,p=peak.load();while(p<v&&!peak.compare_exchange_weak(p,v)){}}
    void release(U ts){std::lock_guard g(publication);auto i=active.find(ts);if(i==active.end())std::terminate();if(!--i->second)active.erase(i);}
public:
    class Snapshot{
        friend class Engine;
        Engine* owner;
        U timestamp;
        Snapshot(Engine* e,U t):owner(e),timestamp(t){}
    public:
        Snapshot(const Snapshot&)=delete;Snapshot& operator=(const Snapshot&)=delete;
        Snapshot(Snapshot&&)=delete;Snapshot& operator=(Snapshot&&)=delete;
        ~Snapshot(){owner->release(timestamp);}
        U ts()const{return timestamp;}
    };
    Engine(Sz n,Sz count,bool parallel=false):keys(n),frontier(parallel),retained(n*sizeof(Version)),peak(n*sizeof(Version)){
        for(Sz s=0;s<count;++s)shards.push_back(std::make_unique<Shard>());
        for(Sz k=0;k<n;++k)shard(k).rows.emplace_back(k);
    }
    void test_hooks(std::atomic<bool>& pause,std::atomic<bool>& first,std::atomic<bool>& second){
        pause_first=&pause;first_reserved=&first;second_installed=&second;
    }
    Snapshot begin(){
        std::lock_guard g(publication);
        ++active[published];return Snapshot(this,published);
    }
    Row read(const Snapshot& s,Sz k)const{
        check(s.owner==this&&k<keys,"invalid snapshot/key");
        std::shared_lock lock(shard(k).latch);return cell(k).read(s.ts());
    }
    // Atomic two-key write set; first-committer-wins under snapshot isolation.
    // Publication lock serializes writers and snapshot registration, not reads.
    bool commit(const Snapshot& s,Sz a,U av,Sz b,U bv){
        check(s.owner==this&&a<keys&&b<keys&&a!=b,"invalid write set");
        const auto lo=std::min(a%shards.size(),b%shards.size()),hi=std::max(a%shards.size(),b%shards.size());
        std::unique_lock<std::mutex> serial(publication,std::defer_lock);
        if(!frontier)serial.lock();
        U ts;
        {
            std::unique_lock l(shards[lo]->latch);
            std::unique_lock<std::shared_mutex> h;
            if(lo!=hi)h=std::unique_lock(shards[hi]->latch);
            auto& x=cell(a);auto& y=cell(b);
            if(x.latest()>s.ts()||y.latest()>s.ts())return false;
            if(frontier){
                std::lock_guard g(publication);ts=reserve_locked();
            }else ts=published+1;
            if(first_reserved&&ts==1){
                first_reserved->store(true,std::memory_order_release);
                while(pause_first->load(std::memory_order_acquire))std::this_thread::yield();
            }
            // Fail-stop on allocation errors; no recoverable partial mutation.
            add(x.write(ts,av)+y.write(ts,bv));
            if(!frontier){published=ts;return true;}
            {std::lock_guard g(publication);complete_locked(ts);}
        }
        // Never wait for earlier tickets while holding shard latches.
        if(second_installed&&ts==2)second_installed->store(true,std::memory_order_release);
        std::unique_lock g(publication);
        visible.wait(g,[&]{return published>=ts;});
        return true;
    }
    void gc(){
        U horizon;
        {std::lock_guard g(publication);horizon=active.empty()?published:active.begin()->first;}
        // New snapshots cannot predate horizon. Never hold a shard latch
        // while taking publication; GC and commit therefore cannot deadlock.
        for(auto& sh:shards){
            std::unique_lock l(sh->latch);U freed=0;
            for(auto& r:sh->rows)freed+=r.gc(horizon);
            retained.fetch_sub(freed);
        }
    }
    U bytes()const{return retained.load();}
    U peak_bytes()const{return peak.load();}
    std::pair<U,U> frontier_stats()const{std::lock_guard g(publication);return {pending_peak,out_of_order};}
};
template<bool H>void self_test(bool frontier){
    Engine<H> e(4,2,frontier);
    {
        auto old=e.begin(),conflict=e.begin();
        check(e.commit(old,0,initial-1,1,initial+1),"initial commit");
        check(!e.commit(conflict,0,initial-2,2,initial+2),"write conflict must abort entire set");
        for(U i=2;i<=160;++i){
            auto s=e.begin();check(e.commit(s,0,initial-i,1,initial+i),"serial commit");
            e.gc();check(e.read(old,0)[0]==initial&&e.read(old,1)[0]==initial,"pinned snapshot");
        }
        auto now=e.begin();
        check(e.read(now,0)[0]==initial-160&&e.read(now,1)[0]==initial+160&&e.read(now,2)[0]==initial,"latest/atomic abort");
    }
    e.gc();check(e.bytes()==4*sizeof(Version),"final GC");
    // Disjoint concurrent write sets are permitted by SI, not serializability.
    auto a=e.begin(),b=e.begin();
    check(e.commit(a,0,1,1,2)&&e.commit(b,2,3,3,4),"disjoint write sets");
}
template<bool H>void concurrent_oracle(bool frontier){
    Engine<H> e(4,2,frontier);
    std::atomic<bool> done{false};
    std::barrier gate(3);
    std::thread writer([&]{
        gate.arrive_and_wait();
        for(U t=1;t<=2048;++t){
            auto s=e.begin();check(s.ts()==t-1,"single writer timestamp");
            check(e.commit(s,0,initial-t,1,initial+t),"single writer commit");
        }
        done.store(true,std::memory_order_release);
    });
    std::thread collector([&]{
        gate.arrive_and_wait();
        do{e.gc();std::this_thread::yield();}while(!done.load(std::memory_order_acquire));
    });
    {
        auto pinned=e.begin();
        check(pinned.ts()==0,"pinned initial");
        gate.arrive_and_wait();
        do{
            auto s=e.begin();
            check(e.read(s,0)[0]==initial-s.ts()&&e.read(s,1)[0]==initial+s.ts(),"concurrent exact snapshot oracle");
            check(e.read(pinned,0)[0]==initial&&e.read(pinned,1)[0]==initial,"concurrent pinned snapshot");
            std::this_thread::yield();
        }while(!done.load(std::memory_order_acquire));
        writer.join();collector.join();
    }
    e.gc();check(e.bytes()==4*sizeof(Version),"concurrent final GC");
}
void gap_test(){
    Engine<true> e(4,4,true);
    std::atomic<bool> pause{true},first{false},second{false},returned{false};
    e.test_hooks(pause,first,second);
    std::thread a([&]{auto s=e.begin();check(e.commit(s,0,initial-1,1,initial+1),"first gap commit");});
    while(!first.load(std::memory_order_acquire))std::this_thread::yield();
    std::thread b([&]{auto s=e.begin();check(e.commit(s,2,initial-2,3,initial+2),"second gap commit");returned.store(true);});
    while(!second.load(std::memory_order_acquire))std::this_thread::yield();
    {
        auto s=e.begin();check(s.ts()==0&&!returned.load(),"frontier crossed hole");
        check(e.read(s,2)[0]==initial&&e.read(s,3)[0]==initial,"unpublished write visible");
        // GC would block on paused shard, so run after gap closes.
        pause.store(false,std::memory_order_release);
        a.join();b.join();
        check(e.read(s,0)[0]==initial&&e.read(s,2)[0]==initial,"old snapshot changed");
        check(e.frontier_stats()==std::pair<U,U>{2,1},"gap stats");
        auto fresh=e.begin();check(fresh.ts()==2&&e.read(fresh,0)[0]==initial-1&&e.read(fresh,2)[0]==initial-2,"frontier not advanced");
    }
    e.gc();check(e.bytes()==4*sizeof(Version),"gap final GC");
}
struct Gate{
    std::atomic<U> next{0},serving{0},attempts{0};
    std::atomic<unsigned> score{0};
    U enter(){U n=next.fetch_add(1);for(;;){U s=serving.load(std::memory_order_acquire);if(s==n)return n;serving.wait(s,std::memory_order_acquire);}}
    void leave(U n){serving.store(n+1,std::memory_order_release);serving.notify_all();}
    void observe(bool ok){
        unsigned x=score.load(),y;
        do{y=ok?(x?x-1:0):std::min(16U,x+4);}while(!score.compare_exchange_weak(x,y));
    }
};
struct Result{U commits=0,aborts=0,reads=0,checksum=0,queued=0,probes=0;std::vector<U> lat,abort_lat;std::vector<int64_t> delta;};
template<bool H>void benchmark(const std::string& mode,Sz keys,Sz shards,Sz writers,Sz readers,Sz ops,Sz hold,Sz hot,Sz gc_us,U seed){
    Engine<H> e(keys,shards,mode!="serialized");
    auto gates=std::make_unique<Gate[]>(keys/2);
    std::vector<Result> w(writers),r(readers);
    for(auto& x:w){x.delta.resize(keys);x.lat.reserve(ops/16+1);x.abort_lat.reserve(ops/16+1);}
    for(auto& x:r)x.lat.reserve(ops/16+1);
    std::vector<U> gc_lat;
    std::atomic<bool> stop{false};
    U start=0;
    std::barrier ready(static_cast<std::ptrdiff_t>(writers+readers+2),[&]() noexcept{start=ns();});
    std::vector<std::thread> threads;
    for(Sz t=0;t<writers;++t)threads.emplace_back([&,t]{
        std::mt19937_64 rng(seed+t+1);auto& out=w[t];ready.arrive_and_wait();
        for(Sz i=0;i<ops;++i){
            auto choose=rng(),key=rng(),dir=rng();
            Sz a=2*(choose%100<hot?0:key%(keys/2)),b=a+1;
            if(dir&1)std::swap(a,b);
            U begin=ns();bool ok;
            auto& g=gates[a/2];
            bool queued=mode=="queued";
            if(mode=="adaptive"){
                U n=g.attempts.fetch_add(1);
                const bool probe=n%16==0;
                queued=g.score.load()>=4&&!probe;
                if(probe)++out.probes;
            }
            U ticket=0;
            if(queued){ticket=g.enter();++out.queued;}
            {
                auto s=e.begin();
                auto av=e.read(s,a)[0],bv=e.read(s,b)[0];
                check(av>0,"balance underflow");
                ok=e.commit(s,a,av-1,b,bv+1);
            }
            if(queued)g.leave(ticket);
            else if(mode=="adaptive")g.observe(ok);
            if(ok){++out.commits;--out.delta[a];++out.delta[b];}else ++out.aborts;
            if(i%16==0)(ok?out.lat:out.abort_lat).push_back(ns()-begin);
        }
    });
    for(Sz t=0;t<readers;++t)threads.emplace_back([&,t]{
        std::mt19937_64 rng(seed+100000+t);auto& out=r[t];ready.arrive_and_wait();
        for(Sz i=0;i<ops;){
            auto s=e.begin();
            for(Sz j=0;j<hold&&i<ops;++j,++i){
                auto choose=rng(),key=rng();Sz a=2*(choose%100<hot?0:key%(keys/2));
                U begin=ns();auto x=e.read(s,a),y=e.read(s,a+1);
                check(x[0]+y[0]==2*initial,"snapshot atomicity violation");
                for(Sz c=1;c<x.size();++c)check(x[c]==a*131+c&&y[c]==(a+1)*131+c,"payload corruption");
                out.checksum^=x[0];++out.reads;
                if(i%16==0)out.lat.push_back(ns()-begin);
            }
        }
    });
    std::thread collector([&]{
        ready.arrive_and_wait();
        while(!stop.load()){
            U t=ns();e.gc();gc_lat.push_back(ns()-t);
            std::this_thread::sleep_for(std::chrono::microseconds(gc_us));
        }
    });
    ready.arrive_and_wait();
    for(auto& t:threads)t.join();
    U end=ns();stop.store(true);collector.join();
    U commits=0,aborts=0,reads=0,queued=0,probes=0;
    std::vector<U> wl,al,rl;
    for(auto& x:w){commits+=x.commits;aborts+=x.aborts;queued+=x.queued;probes+=x.probes;wl.insert(wl.end(),x.lat.begin(),x.lat.end());al.insert(al.end(),x.abort_lat.begin(),x.abort_lat.end());}
    for(auto& x:r){reads+=x.reads;rl.insert(rl.end(),x.lat.begin(),x.lat.end());}
    check(commits+aborts==writers*ops&&reads==readers*ops,"transaction accounting");
    {
        auto s=e.begin();
        for(Sz k=0;k<keys;++k){
            int64_t expected=initial;for(auto& x:w)expected+=x.delta[k];
            check(e.read(s,k)[0]==U(expected),"final per-key committed delta mismatch");
        }
    }
    U before=e.bytes(),peak=e.peak_bytes();e.gc();U after=e.bytes();
    check(after==keys*sizeof(Version),"history remains after final GC");
    rusage usage{};check(getrusage(RUSAGE_SELF,&usage)==0,"getrusage");
    double sec=double(end-start)/1e9;
    const auto [pending_peak,out_of_order]=e.frontier_stats();
    std::cout<<commits<<','<<aborts<<','<<reads<<','<<commits/sec<<','<<reads/sec<<','<<(commits+reads)/sec<<','<<pct(wl,990)<<','<<pct(al,990)<<','<<pct(rl,990)<<','<<wl.size()<<','<<al.size()<<','<<rl.size()<<','<<gc_lat.size()<<','<<pct(gc_lat,990)<<','<<before<<','<<peak<<','<<after<<','<<usage.ru_maxrss<<','<<queued<<','<<probes<<','<<pending_peak<<','<<out_of_order<<'\n';
}
int main(int argc,char** argv)try{
    if(argc==2&&std::string(argv[1])=="--self-test"){for(bool frontier:{false,true}){self_test<true>(frontier);concurrent_oracle<true>(frontier);}gap_test();std::cout<<"PASS SI, exact concurrent snapshots, publication-gap invisibility and reclamation\n";return 0;}
    check(argc==11,"mode keys shards writers readers ops hold hot gc_us seed");
    std::string mode=argv[1];
    Sz k=std::stoull(argv[2]),s=std::stoull(argv[3]),w=std::stoull(argv[4]),r=std::stoull(argv[5]),o=std::stoull(argv[6]),h=std::stoull(argv[7]),hot=std::stoull(argv[8]),g=std::stoull(argv[9]);U seed=std::stoull(argv[10]);
    check(k>=2&&k%2==0&&k<=65536&&s&&s<=k&&w&&w<=64&&r&&r<=64&&o>=64&&o<=1000000&&h&&hot<=100&&g&&g<=1000000,"invalid args");
    if(mode=="serialized"||mode=="optimistic"||mode=="queued"||mode=="adaptive")benchmark<true>(mode,k,s,w,r,o,h,hot,g,seed);
    else throw std::runtime_error("invalid mode");
    return 0;
}catch(const std::exception& e){std::cerr<<e.what()<<'\n';return 1;}
