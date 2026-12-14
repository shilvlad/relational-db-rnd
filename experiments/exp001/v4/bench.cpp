// EXP-001 v4: equal execution-thread budget, direct vs routed.
#include <algorithm>
#include <atomic>
#include <barrier>
#include <chrono>
#include <cmath>
#include <cstdint>
#include <cstdlib>
#include <ctime>
#include <iostream>
#include <limits>
#include <memory>
#include <mutex>
#include <random>
#include <stdexcept>
#include <string>
#include <thread>
#include <vector>
#include <pthread.h>
#include <sched.h>
using Clock=std::chrono::steady_clock;
uint64_t ns(){return std::chrono::duration_cast<std::chrono::nanoseconds>(Clock::now().time_since_epoch()).count();}
uint64_t cpu_ns(){timespec t{};if(clock_gettime(CLOCK_PROCESS_CPUTIME_ID,&t))std::abort();return uint64_t(t.tv_sec)*1000000000+t.tv_nsec;}
struct alignas(64) Row{uint64_t value;};
struct alignas(64) Stripe{std::mutex mutex;};
struct Op{size_t key=0;bool write=false;uint64_t due=0,attempt=0,finish=0,reply=0;bool rejected=false;};
struct alignas(64) Cursor{std::atomic<size_t> v{0};};
static_assert(std::atomic<size_t>::is_always_lock_free);
class Channel{
    std::vector<Op*> slots;
    Cursor head,tail;
    std::mutex mutex;
    const bool locked;
    size_t push_impl(const std::vector<Op*>& batch){
        auto h=head.v.load(std::memory_order_relaxed),t=tail.v.load(std::memory_order_acquire);
        auto n=std::min(batch.size(),slots.size()-(h-t));
        for(size_t i=0;i<n;++i)slots[(h+i)%slots.size()]=batch[i];
        if(n)head.v.store(h+n,std::memory_order_release);
        return n;
    }
    size_t pop_impl(std::vector<Op*>& batch,size_t limit){
        auto t=tail.v.load(std::memory_order_relaxed),h=head.v.load(std::memory_order_acquire);
        auto n=std::min(limit,h-t);
        for(size_t i=0;i<n;++i)batch.push_back(slots[(t+i)%slots.size()]);
        if(n)tail.v.store(t+n,std::memory_order_release);
        return n;
    }
public:
    Channel(size_t cap,bool lock):slots(cap),locked(lock){}
    size_t push(const std::vector<Op*>& b){if(locked){std::lock_guard g(mutex);return push_impl(b);}return push_impl(b);}
    size_t pop(std::vector<Op*>& b,size_t n){if(locked){std::lock_guard g(mutex);return pop_impl(b,n);}return pop_impl(b,n);}
};
std::vector<int> cpus(){cpu_set_t m;CPU_ZERO(&m);if(sched_getaffinity(0,sizeof(m),&m))throw std::runtime_error("affinity");std::vector<int> v;for(int i=0;i<CPU_SETSIZE;++i)if(CPU_ISSET(i,&m))v.push_back(i);return v;}
void pin(int c){cpu_set_t m;CPU_ZERO(&m);CPU_SET(c,&m);if(pthread_setaffinity_np(pthread_self(),sizeof(m),&m))std::abort();}
uint64_t pct(const std::vector<uint64_t>& x,size_t p){return x.empty()?0:x[(x.size()*p+999)/1000-1];}
int main(int argc,char** argv)try{
    if(argc==2&&std::string(argv[1])=="--self-test"){
        for(bool locked:{false,true}){
            Channel q(3,locked);Op a,b,c,d;std::vector<Op*> in{&a,&b,&c,&d},out;
            if(q.push(in)!=3||q.push(in)!=0||q.pop(out,2)!=2||out!=std::vector<Op*>{&a,&b})throw std::runtime_error("ring full/FIFO");
            if(q.push(std::vector<Op*>{&d,&a})!=2)throw std::runtime_error("ring wrap push");
            out.clear();
            if(q.pop(out,4)!=3||out!=std::vector<Op*>{&c,&d,&a}||q.pop(out,4)!=0)throw std::runtime_error("ring wrap/FIFO");
        }
        std::cout<<"PASS channel capacity and wraparound\n";return 0;
    }
    if(argc!=15)throw std::runtime_error("mode transport workers clients keys rate duration_ms workload write_pct capacity batch pin first_touch seed");
    const std::string mode=argv[1],transport=argv[2],workload=argv[8],touch=argv[13];
    const bool direct=mode=="direct";
    const size_t W=std::stoull(argv[3]),C=std::stoull(argv[4]),K=std::stoull(argv[5]),rate=std::stoull(argv[6]),ms=std::stoull(argv[7]),wr=std::stoull(argv[9]),cap=std::stoull(argv[10]),batch=std::stoull(argv[11]),pinned=std::stoull(argv[12]);
    const uint64_t seed=std::stoull(argv[14]);
    if((!direct&&mode!="shared"&&mode!="affinity"&&mode!="owner")||(transport!="spsc"&&transport!="mutex")||(workload!="uniform"&&workload!="hot"&&workload!="local"&&workload!="zipf")||(touch!="main"&&touch!="worker")||!W||W>128||!C||C>128||K<W||K>(1ULL<<25)||rate<C||rate>100000000||!ms||ms>60000||wr>100||!cap||cap>65536||!batch||batch>4096||pinned>1||(touch=="worker"&&!pinned))throw std::runtime_error("invalid arguments");
    const uint64_t offered=uint64_t(rate)*ms/1000;
    if(offered<C||offered>5000000||uint64_t(W)*C*cap>8000000)throw std::runtime_error("trace/channel budget exceeded");
    const auto allowed=cpus();if(pinned&&W+C>allowed.size())throw std::runtime_error("not enough CPUs");
    const size_t T=W+C, generators=direct?T:C;
    std::vector<std::unique_ptr<Row[]>> rows(W);
    std::vector<size_t> sizes(W);
    for(size_t w=0;w<W;++w){sizes[w]=(K-1-w)/W+1;rows[w].reset(new Row[sizes[w]]);if(touch=="main")for(size_t i=0;i<sizes[w];++i)rows[w][i].value=0;}
    auto stripes=std::make_unique<Stripe[]>(256);
    std::vector<std::unique_ptr<Channel>> channels;
    if(!direct)for(size_t i=0;i<W*C;++i)channels.emplace_back(std::make_unique<Channel>(cap,transport=="mutex"));
    std::vector<double> cdf;
    if(workload=="zipf"){double sum=0;for(size_t k=0;k<K;++k){sum+=1/std::pow(double(k+1),1.1);cdf.push_back(sum);}for(auto& x:cdf)x/=sum;cdf.back()=1;}
    std::vector<std::vector<Op>> traces(generators);
    // One trace for every matched mode, independent of generator count.
    // Locality is defined against the routed producer/shard, not thread ID
    // of the direct baseline; both see the exact same global key sequence.
    uint64_t digest=14695981039346656037ULL;
    std::mt19937_64 rng(seed);
    for(uint64_t i=0;i<offered;++i){
        auto r=rng(),k=rng(),u=rng();size_t key=k%K,source=i%C;
        if(workload=="hot"&&r%100<50)key=0;
        if(workload=="local"&&r%100<95)key=source%W+W*(k%sizes[source%W]);
        if(workload=="zipf")key=std::lower_bound(cdf.begin(),cdf.end(),double(k>>11)*0x1.0p-53)-cdf.begin();
        Op op;op.key=key;op.write=u%100<wr;op.due=i*1000000000ULL/rate;
        for(uint64_t v:{uint64_t(key),uint64_t(op.write),op.due}){digest^=v;digest*=1099511628211ULL;}
        traces[i%generators].push_back(op);
    }
    std::atomic<bool> done{false};uint64_t start=0,cpu_start=0;
    std::barrier gate(static_cast<std::ptrdiff_t>(W+C),[&]() noexcept{cpu_start=cpu_ns();start=ns()+1000000;});
    std::vector<std::thread> workers,clients;
    struct alignas(64) BatchStats{uint64_t calls=0,max_accepted=0;};
    std::vector<BatchStats> stats(C);
    if(!direct)for(size_t w=0;w<W;++w)workers.emplace_back([&,w]{
        if(pinned)pin(allowed[w]);
        if(touch=="worker")for(size_t i=0;i<sizes[w];++i)rows[w][i].value=0;
        std::vector<Op*> buf;buf.reserve(batch);gate.arrive_and_wait();
        while(ns()<start)std::this_thread::yield();
        size_t cursor=0;
        while(true){
            bool final=done.load(std::memory_order_acquire),found=false;
            for(size_t j=0;j<C;++j){
                size_t c=(cursor+j)%C;buf.clear();
                if(!channels[c*W+w]->pop(buf,batch))continue;
                found=true;
                for(auto* op:buf){
                    auto& row=rows[op->key%W][op->key/W];
                    if(mode=="owner"){if(op->write)++row.value;op->reply=row.value;}
                    else{std::lock_guard g(stripes[op->key%256].mutex);if(op->write)++row.value;op->reply=row.value;}
                    op->finish=ns();
                }
            }
            cursor=(cursor+1)%C;
            if(!found){if(final)break;std::this_thread::yield();}
        }
    });
    if(!direct)for(size_t c=0;c<C;++c)clients.emplace_back([&,c]{
        if(pinned)pin(allowed[W+c]);
        std::vector<std::vector<Op*>> pending(W);
        for(auto& b:pending)b.reserve(batch);
        auto& trace=traces[c];gate.arrive_and_wait();
        size_t i=0;
        while(i<trace.size()){
            auto now=ns();
            if(now<start+trace[i].due){std::this_thread::yield();continue;}
            for(auto& b:pending)b.clear();
            size_t n=0;
            while(i<trace.size()&&n<batch&&start+trace[i].due<=now){
                auto& op=trace[i];op.attempt=ns();
                size_t w=mode=="shared"?(c+i)%W:op.key%W;
                pending[w].push_back(&op);++i;++n;
            }
            for(size_t w=0;w<W;++w)if(!pending[w].empty()){
                const auto accepted=channels[c*W+w]->push(pending[w]);
                ++stats[c].calls;stats[c].max_accepted=std::max(stats[c].max_accepted,uint64_t(accepted));
                for(size_t j=accepted;j<pending[w].size();++j)pending[w][j]->rejected=true;
            }
        }
    });
    if(direct)for(size_t c=0;c<T;++c)clients.emplace_back([&,c]{
        if(pinned)pin(allowed[c]);
        if(touch=="worker"&&c<W)for(size_t i=0;i<sizes[c];++i)rows[c][i].value=0;
        gate.arrive_and_wait();
        for(auto& op:traces[c]){
            while(ns()<start+op.due)std::this_thread::yield();
            op.attempt=ns();
            {std::lock_guard g(stripes[op.key%256].mutex);
             auto& row=rows[op.key%W][op.key/W];
             if(op.write)++row.value;
             op.reply=row.value;}
            op.finish=ns();
        }
    });
    for(auto& t:clients)t.join();
    done.store(true,std::memory_order_release);
    for(auto& t:workers)t.join();
    const auto cpu_end=cpu_ns();
    std::vector<uint64_t> expected(K),latency,lag,service;
    uint64_t rejected=0,completed=0,in_window=0,last=start+ms*1000000ULL;
    std::vector<Op*> accepted;
    for(auto& trace:traces)for(auto& op:trace){
        const auto due=start+op.due;
        if(op.attempt<due)throw std::runtime_error("early attempt");
        lag.push_back(op.attempt-due);
        if(op.rejected){if(op.finish)throw std::runtime_error("rejected completed");++rejected;continue;}
        if(!op.finish||op.finish<op.attempt)throw std::runtime_error("lost accepted request");
        expected[op.key]+=op.write;++completed;in_window+=op.finish<=start+ms*1000000ULL;
        last=std::max(last,op.finish);latency.push_back(op.finish-due);service.push_back(op.finish-op.attempt);accepted.push_back(&op);
    }
    if(completed+rejected!=offered)throw std::runtime_error("accounting");
    for(size_t k=0;k<K;++k)if(rows[k%W][k/W].value!=expected[k])throw std::runtime_error("lost update");
    // Counter linearizability: write versions unique; equal-version reads commute.
    std::sort(accepted.begin(),accepted.end(),[](auto* a,auto* b){if(a->key!=b->key)return a->key<b->key;if(a->reply!=b->reply)return a->reply<b->reply;return a->write>b->write;});
    size_t pos=0;
    while(pos<accepted.size()){
        size_t key=accepted[pos]->key;uint64_t version=0,prior_attempt=0;
        while(pos<accepted.size()&&accepted[pos]->key==key){
            auto v=accepted[pos]->reply;bool write=accepted[pos]->write;
            if(write){if(v!=++version)throw std::runtime_error("bad write version");}
            else if(v!=version)throw std::runtime_error("bad read version");
            uint64_t min_finish=std::numeric_limits<uint64_t>::max(),max_attempt=0;size_t n=0;
            do{auto* op=accepted[pos++];min_finish=std::min(min_finish,op->finish);max_attempt=std::max(max_attempt,op->attempt);++n;}while(pos<accepted.size()&&accepted[pos]->key==key&&accepted[pos]->reply==v&&accepted[pos]->write==write);
            if((write&&n!=1)||prior_attempt>min_finish)throw std::runtime_error("history order");
            prior_attempt=std::max(prior_attempt,max_attempt);
        }
        if(version!=expected[key])throw std::runtime_error("history final");
    }
    for(auto* v:{&latency,&lag,&service})std::sort(v->begin(),v->end());
    uint64_t publications=0,max_accepted=0;
    for(const auto& st:stats){publications+=st.calls;max_accepted=std::max(max_accepted,st.max_accepted);}
    std::cout<<offered<<','<<completed<<','<<rejected<<','<<in_window<<','<<double(completed)*1e9/double(last-start)<<','<<double(in_window)*1000/ms<<','<<pct(latency,500)<<','<<pct(latency,990)<<','<<pct(latency,999)<<','<<pct(lag,990)<<','<<pct(service,990)<<','<<last-start-ms*1000000ULL<<','<<publications<<','<<max_accepted<<','<<(completed?double(cpu_end-cpu_start)/completed:0)<<','<<digest<<'\n';
    return 0;
}catch(const std::exception& e){std::cerr<<e.what()<<'\n';return 1;}
