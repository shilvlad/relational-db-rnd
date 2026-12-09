// EXP-001: compare routing and ownership with identical request transport.
#include <algorithm>
#include <cmath>
#include <ctime>
#include <deque>
#include <condition_variable>
#include <pthread.h>
#include <sched.h>
#include <cstdlib>
#include <limits>
#include <atomic>
#include <barrier>
#include <chrono>
#include <cstdint>
#include <iostream>
#include <memory>
#include <mutex>
#include <random>
#include <stdexcept>
#include <string>
#include <thread>
#include <vector>
using Clock = std::chrono::steady_clock;
struct alignas(64) Row { uint64_t value = 0; };
struct alignas(64) Stripe { std::mutex lock; };
struct Request { size_t key; bool write; };
struct alignas(64) Mailbox {
    // 0=idle, positive=worker+1, -1=completed. Single outstanding request.
    std::atomic<int> state{0};
    Request request{};
    uint64_t reply=0;
};
struct Queue {
    std::mutex lock;
    std::condition_variable cv;
    std::deque<size_t> pending;
};
std::vector<int> allowed_cpus() {
    cpu_set_t mask;
    CPU_ZERO(&mask);
    if (sched_getaffinity(0,sizeof(mask),&mask)!=0) throw std::runtime_error("sched_getaffinity failed");
    std::vector<int> cpus;
    for(int i=0;i<CPU_SETSIZE;++i) if(CPU_ISSET(i,&mask)) cpus.push_back(i);
    return cpus;
}
void pin_to(int cpu) {
    cpu_set_t mask;
    CPU_ZERO(&mask); CPU_SET(cpu,&mask);
    if(pthread_setaffinity_np(pthread_self(),sizeof(mask),&mask)!=0) {
        std::cerr<<"pthread_setaffinity_np failed\n"; std::abort();
    }
}
uint64_t cpu_ns() {
    timespec ts{};
    if(clock_gettime(CLOCK_PROCESS_CPUTIME_ID,&ts)!=0) std::abort();
    return uint64_t(ts.tv_sec)*1000000000ULL+uint64_t(ts.tv_nsec);
}
struct History {
    size_t key; bool write;
    uint64_t value, begin, end;
};
struct ClientResult { std::vector<uint64_t> ns; std::vector<History> history; uint64_t writes=0, checksum=0; Clock::time_point start, end; };
uint64_t percentile(const std::vector<uint64_t>& v, size_t p) {
    return v[(v.size()*p+999)/1000-1];
}
int main(int argc, char** argv) try {
    if (argc != 14) throw std::runtime_error("usage: bench direct|shared|affinity|owner workers clients keys ops uniform|hot|zipf|local seed write_pct pin(0|1) scan|queue sample_every stripes verify(0|1)");
    const std::string mode=argv[1], workload=argv[6];
    const size_t workers=std::stoull(argv[2]), clients=std::stoull(argv[3]), keys=std::stoull(argv[4]), ops=std::stoull(argv[5]);
    const uint64_t seed=std::stoull(argv[7]);
    const size_t write_pct=std::stoull(argv[8]), pin=std::stoull(argv[9]), sample_every=std::stoull(argv[11]), stripe_count=std::stoull(argv[12]);
    const std::string transport=argv[10];
    const size_t verify=std::stoull(argv[13]);
    const bool direct=mode=="direct";
    const bool queued=transport=="queue";
    if ((mode!="direct" && mode!="shared" && mode!="affinity" && mode!="owner") || (workload!="uniform" && workload!="hot" && workload!="zipf" && workload!="local") || !workers || workers>256 || !clients || clients>1024 || keys<workers || keys>(1ULL<<27) || ops<64 || ops>10000000 || write_pct>100 || pin>1 || verify>1 || !sample_every || sample_every>ops || !stripe_count || stripe_count>1048576 || (transport!="scan" && transport!="queue") || (direct && queued)) throw std::runtime_error("invalid parameters");
    const size_t warmup=std::min<size_t>(ops/5,10000);
    const auto cpus=allowed_cpus();
    const size_t server_threads=direct ? 0 : workers;
    if(pin && server_threads+clients>cpus.size()) throw std::runtime_error("not enough allowed CPUs for distinct thread placement");
    if (clients > 50000000ULL/(warmup+ops)) throw std::runtime_error("request trace exceeds 50 million entries");
    if(verify && clients > 100000ULL/(warmup+ops)) throw std::runtime_error("history verification limited to 100000 operations");
    std::atomic<uint64_t> event{0};
    std::vector<double> zipf;
    if(workload=="zipf"){
        zipf.reserve(keys);
        double total=0;
        for(size_t k=0;k<keys;++k){total+=1.0/std::pow(double(k+1),1.1);zipf.push_back(total);}
        for(auto& x:zipf)x/=total;
        zipf.back()=1.0;
    }
    // Same physical partition layout in all modes; one cache line per row.
    std::vector<std::vector<Row>> data(workers);
    for(size_t w=0;w<workers;++w) data[w].resize((keys-1-w)/workers+1);
    auto stripes=std::make_unique<Stripe[]>(stripe_count);
    auto boxes=std::make_unique<Mailbox[]>(clients);
    auto queues=std::make_unique<Queue[]>(server_threads);
    std::vector<std::vector<Request>> requests(clients);
    std::vector<uint64_t> expected_by_key(keys,0);
    std::vector<ClientResult> results(clients);
    for(size_t c=0;c<clients;++c){
        std::mt19937_64 rng(seed+0x9e3779b97f4a7c15ULL*(c+1));
        requests[c].reserve(warmup+ops);
        for(size_t i=0;i<warmup+ops;++i){
            // Fixed request stream per client across architectures.
            const uint64_t r=rng(), k=rng(), u=rng();
            size_t key=k%keys;
            if(workload=="hot" && r%100<50) key=0;
            if(workload=="zipf") key=std::lower_bound(zipf.begin(),zipf.end(),double(k>>11)*0x1.0p-53)-zipf.begin();
            if(workload=="local" && r%100<95){
                const size_t owner=c%workers;
                key=owner+workers*(k%data[owner].size());
            }
            requests[c].push_back({key,u%100<write_pct});
            const auto request=requests[c].back();
            expected_by_key[request.key]+=request.write;
        }
        results[c].ns.reserve(ops/sample_every+1);
        if(verify) results[c].history.reserve(warmup+ops);
    }
    std::atomic<bool> stop{false};
    std::barrier ready(static_cast<std::ptrdiff_t>(server_threads+clients));
    uint64_t cpu_start=0;
    std::barrier measured(static_cast<std::ptrdiff_t>(clients),[&]() noexcept {cpu_start=cpu_ns();});
    auto execute=[&](Request r){
        auto& row=data[r.key%workers][r.key/workers];
        if(mode=="owner"){
            if(r.write) ++row.value;
            return row.value;
        }
        std::lock_guard guard(stripes[r.key%stripe_count].lock);
        if(r.write) ++row.value;
        return row.value;
    };
    auto complete=[&](Mailbox& b){
        b.reply=execute(b.request);
        b.state.store(-1,std::memory_order_release);
        if(queued) b.state.notify_one();
    };
    std::vector<std::thread> servers, producers;
    for(size_t w=0;w<server_threads;++w) servers.emplace_back([&,w]{
        if(pin) pin_to(cpus[w]);
        ready.arrive_and_wait();
        if(queued){
            auto& q=queues[w];
            while(true){
                size_t c;
                {
                    std::unique_lock lock(q.lock);
                    q.cv.wait(lock,[&]{return stop.load(std::memory_order_relaxed)||!q.pending.empty();});
                    if(q.pending.empty()) break;
                    c=q.pending.front(); q.pending.pop_front();
                }
                complete(boxes[c]);
            }
            return;
        }
        size_t cursor=w%clients, idle=0;
        while(!stop.load(std::memory_order_relaxed)){
            bool found=false;
            for(size_t j=0;j<clients;++j){
                auto& b=boxes[(cursor+j)%clients];
                if(b.state.load(std::memory_order_acquire)!=int(w+1)) continue;
                complete(b);
                found=true;
            }
            cursor=(cursor+1)%clients;
            if(found) idle=0;
            else if(++idle>=64){std::this_thread::yield(); idle=0;}
        }
    });
    for(size_t c=0;c<clients;++c) producers.emplace_back([&,c]{
        auto& b=boxes[c]; auto& result=results[c];
        if(pin) pin_to(cpus[server_threads+c]);
        ready.arrive_and_wait();
        for(size_t i=0;i<warmup+ops;++i){
            if(i==warmup){measured.arrive_and_wait();result.start=Clock::now();}
            const auto r=requests[c][i];
            const bool sample=i>=warmup && (i-warmup)%sample_every==0;
            const auto begin=sample ? Clock::now() : Clock::time_point{};
            const uint64_t invocation=verify ? event.fetch_add(1) : 0;
            uint64_t reply;
            if(direct) reply=execute(r);
            else {
                b.request=r;
                const size_t target=mode=="shared" ? (c+i)%workers : r.key%workers;
                b.state.store(int(target+1),std::memory_order_release);
                if(queued){
                    auto& q=queues[target];
                    {std::lock_guard lock(q.lock); q.pending.push_back(c);}
                    q.cv.notify_one();
                    int state;
                    while((state=b.state.load(std::memory_order_acquire))!=-1) b.state.wait(state,std::memory_order_acquire);
                } else {
                    size_t spins=0;
                    while(b.state.load(std::memory_order_acquire)!=-1){if(++spins>=64){std::this_thread::yield();spins=0;}}
                }
                reply=b.reply;
                b.state.store(0,std::memory_order_relaxed);
            }
            if(verify) result.history.push_back({r.key,r.write,reply,invocation,event.fetch_add(1)});
            result.checksum+=reply;
            result.writes+=r.write;
            if(sample) result.ns.push_back(std::chrono::duration_cast<std::chrono::nanoseconds>(Clock::now()-begin).count());
        }
        result.end=Clock::now();
    });
    for(auto& t:producers)t.join();
    if(queued){
        stop.store(true,std::memory_order_relaxed);
        for(size_t w=0;w<server_threads;++w){
            {std::lock_guard lock(queues[w].lock);}
            queues[w].cv.notify_all();
        }
    } else stop.store(true,std::memory_order_relaxed);
    for(auto& t:servers)t.join();
    const auto cpu_end=cpu_ns();
    auto start=results[0].start,end=results[0].end;
    uint64_t expected=0, actual=0;
    std::vector<uint64_t> samples;
    for(auto& r:results){start=std::min(start,r.start);end=std::max(end,r.end);expected+=r.writes;samples.insert(samples.end(),r.ns.begin(),r.ns.end());}
    for(size_t key=0;key<keys;++key){
        const auto value=data[key%workers][key/workers].value;
        if(value!=expected_by_key[key]) throw std::runtime_error("per-key final value mismatch");
        actual+=value;
    }
    if(expected!=actual) throw std::runtime_error("lost updates: final sum mismatch");
    if(verify){
        // A counter's returned value fixes its position relative to all increments.
        // Equal-value reads commute; the write returning v precedes reads of v.
        // A linearization exists iff these ordered groups do not violate real-time order.
        std::vector<History> h;
        for(const auto& r:results) h.insert(h.end(),r.history.begin(),r.history.end());
        std::sort(h.begin(),h.end(),[](const auto& a,const auto& b){
            if(a.key!=b.key)return a.key<b.key;
            if(a.value!=b.value)return a.value<b.value;
            return a.write>b.write;
        });
        size_t pos=0;
        while(pos<h.size()){
            const auto key=h[pos].key;
            uint64_t last_write=0, prior_begin=0;
            while(pos<h.size() && h[pos].key==key){
                const auto value=h[pos].value;
                const bool write=h[pos].write;
                if(write){
                    if(value!=++last_write) throw std::runtime_error("history: duplicate or missing increment result");
                } else if(value!=last_write) throw std::runtime_error("history: read of nonexistent counter version");
                uint64_t min_end=std::numeric_limits<uint64_t>::max(),max_begin=0;
                size_t count=0;
                do {
                    min_end=std::min(min_end,h[pos].end);
                    max_begin=std::max(max_begin,h[pos].begin);
                    ++pos; ++count;
                }while(pos<h.size() && h[pos].key==key && h[pos].value==value && h[pos].write==write);
                if((write && count!=1) || prior_begin>min_end) throw std::runtime_error("history: real-time order violated");
                prior_begin=std::max(prior_begin,max_begin);
            }
            if(last_write!=expected_by_key[key]) throw std::runtime_error("history: final version mismatch");
        }
    }
    std::sort(samples.begin(),samples.end());
    const double seconds=std::chrono::duration<double>(end-start).count();
    std::cout<<mode<<','<<transport<<','<<workers<<','<<clients<<','<<server_threads+clients<<','<<keys<<','<<ops<<','<<workload<<','<<seed<<','<<write_pct<<','<<pin<<','<<stripe_count<<','<<sample_every<<','<<verify<<','<<double(clients*ops)/seconds<<','<<percentile(samples,500)<<','<<percentile(samples,950)<<','<<percentile(samples,990)<<','<<percentile(samples,999)<<','<<samples.size()<<','<<double(cpu_end-cpu_start)/double(clients*ops)<<','<<actual<<'\n';
    return 0;
} catch(const std::exception& e){std::cerr<<e.what()<<'\n';return 1;}
