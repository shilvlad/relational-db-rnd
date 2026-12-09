// EXP-001: compare routing and ownership with identical request transport.
#include <algorithm>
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
struct ClientResult { std::vector<uint64_t> ns; uint64_t writes=0, checksum=0; Clock::time_point start, end; };
uint64_t percentile(const std::vector<uint64_t>& v, size_t p) {
    return v[(v.size()*p+99)/100-1];
}
int main(int argc, char** argv) try {
    if (argc != 8) throw std::runtime_error("usage: bench shared|affinity|owner workers clients keys ops uniform|hot seed");
    const std::string mode=argv[1], workload=argv[6];
    const size_t workers=std::stoull(argv[2]), clients=std::stoull(argv[3]), keys=std::stoull(argv[4]), ops=std::stoull(argv[5]);
    const uint64_t seed=std::stoull(argv[7]);
    if ((mode!="shared" && mode!="affinity" && mode!="owner") || (workload!="uniform" && workload!="hot") || !workers || workers>256 || !clients || clients>1024 || keys<workers || keys>(1ULL<<27) || ops<64 || ops>10000000) throw std::runtime_error("invalid parameters");
    const size_t warmup=std::min<size_t>(ops/5,10000), stripe_count=256;
    // Same physical partition layout in all modes; one cache line per row.
    std::vector<std::vector<Row>> data(workers);
    for(size_t w=0;w<workers;++w) data[w].resize((keys-1-w)/workers+1);
    auto stripes=std::make_unique<Stripe[]>(stripe_count);
    auto boxes=std::make_unique<Mailbox[]>(clients);
    std::vector<std::vector<Request>> requests(clients);
    std::vector<uint64_t> expected_by_key(keys,0);
    std::vector<ClientResult> results(clients);
    for(size_t c=0;c<clients;++c){
        std::mt19937_64 rng(seed+0x9e3779b97f4a7c15ULL*(c+1));
        requests[c].reserve(warmup+ops);
        for(size_t i=0;i<warmup+ops;++i){
            // Fixed request stream per client across architectures.
            const uint64_t r=rng(), k=rng(), u=rng();
            requests[c].push_back({workload=="hot" && r%100<50 ? 0 : size_t(k%keys), u%100<20});
            const auto request=requests[c].back();
            expected_by_key[request.key]+=request.write;
        }
        results[c].ns.reserve(ops/64+1);
    }
    std::atomic<bool> stop{false};
    std::barrier ready(static_cast<std::ptrdiff_t>(workers+clients));
    std::barrier measured(static_cast<std::ptrdiff_t>(clients));
    std::vector<std::thread> servers, producers;
    for(size_t w=0;w<workers;++w) servers.emplace_back([&,w]{
        ready.arrive_and_wait();
        size_t cursor=w%clients, idle=0;
        while(!stop.load(std::memory_order_relaxed)){
            bool found=false;
            for(size_t j=0;j<clients;++j){
                auto& b=boxes[(cursor+j)%clients];
                if(b.state.load(std::memory_order_acquire)!=int(w+1)) continue;
                const auto r=b.request;
                auto& row=data[r.key%workers][r.key/workers];
                if(mode=="owner") {
                    if(r.write) ++row.value;
                    b.reply=row.value;
                } else {
                    std::lock_guard guard(stripes[r.key%stripe_count].lock);
                    if(r.write) ++row.value;
                    b.reply=row.value;
                }
                b.state.store(-1,std::memory_order_release);
                found=true;
            }
            cursor=(cursor+1)%clients;
            if(found) idle=0;
            else if(++idle>=64){std::this_thread::yield(); idle=0;}
        }
    });
    for(size_t c=0;c<clients;++c) producers.emplace_back([&,c]{
        auto& b=boxes[c]; auto& result=results[c];
        ready.arrive_and_wait();
        for(size_t i=0;i<warmup+ops;++i){
            if(i==warmup){measured.arrive_and_wait();result.start=Clock::now();}
            const auto r=requests[c][i];
            const bool sample=i>=warmup && (i-warmup)%64==0;
            const auto begin=sample ? Clock::now() : Clock::time_point{};
            b.request=r;
            const size_t target=mode=="shared" ? (c+i)%workers : r.key%workers;
            b.state.store(int(target+1),std::memory_order_release);
            size_t spins=0;
            while(b.state.load(std::memory_order_acquire)!=-1){if(++spins>=64){std::this_thread::yield();spins=0;}}
            result.checksum+=b.reply;
            result.writes+=r.write;
            b.state.store(0,std::memory_order_relaxed);
            if(sample) result.ns.push_back(std::chrono::duration_cast<std::chrono::nanoseconds>(Clock::now()-begin).count());
        }
        result.end=Clock::now();
    });
    for(auto& t:producers)t.join();
    stop.store(true,std::memory_order_relaxed);
    for(auto& t:servers)t.join();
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
    std::sort(samples.begin(),samples.end());
    const double seconds=std::chrono::duration<double>(end-start).count();
    std::cout<<mode<<','<<workers<<','<<clients<<','<<keys<<','<<ops<<','<<workload<<','<<seed<<','<<double(clients*ops)/seconds<<','<<percentile(samples,50)<<','<<percentile(samples,95)<<','<<percentile(samples,99)<<','<<samples.size()<<','<<actual<<'\n';
    return 0;
} catch(const std::exception& e){std::cerr<<e.what()<<'\n';return 1;}
