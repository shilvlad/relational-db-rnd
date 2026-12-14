// EXP-001 v5: atomic multi-row in-memory transactions, equal thread budget.
#include <algorithm>
#include <array>
#include <atomic>
#include <barrier>
#include <chrono>
#include <cstdint>
#include <cstdlib>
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
#include <time.h>
using U=uint64_t;
using Clock=std::chrono::steady_clock;
U ns(){return std::chrono::duration_cast<std::chrono::nanoseconds>(Clock::now().time_since_epoch()).count();}
U cpu_ns(){timespec t{};if(clock_gettime(CLOCK_PROCESS_CPUTIME_ID,&t))std::abort();return U(t.tv_sec)*1000000000+t.tv_nsec;}
void check(bool v,const char* msg){if(!v)throw std::runtime_error(msg);}
std::vector<int> cpus(){cpu_set_t m;CPU_ZERO(&m);check(sched_getaffinity(0,sizeof(m),&m)==0,"affinity");std::vector<int> v;for(int i=0;i<CPU_SETSIZE;++i)if(CPU_ISSET(i,&m))v.push_back(i);return v;}
void pin(int c){cpu_set_t m;CPU_ZERO(&m);CPU_SET(c,&m);if(pthread_setaffinity_np(pthread_self(),sizeof(m),&m))std::abort();}
struct alignas(64) Row{U version;};
struct alignas(64) Stripe{std::mutex lock;};
struct Op{size_t group=0;bool write=false,rejected=false;U due=0,attempt=0,finish=0,reply=0;};
struct alignas(64) Cursor{std::atomic<size_t> v{0};};
class Ring{
    std::vector<Op*> slots;Cursor head,tail;
public:
    explicit Ring(size_t n):slots(n){}
    bool push(Op* p){auto h=head.v.load(std::memory_order_relaxed),t=tail.v.load(std::memory_order_acquire);if(h-t==slots.size())return false;slots[h%slots.size()]=p;head.v.store(h+1,std::memory_order_release);return true;}
    Op* pop(){auto t=tail.v.load(std::memory_order_relaxed),h=head.v.load(std::memory_order_acquire);if(t==h)return nullptr;auto p=slots[t%slots.size()];tail.v.store(t+1,std::memory_order_release);return p;}
};
constexpr size_t stripes=4096,max_width=8;
struct Group{
    std::array<Row*,max_width> rows{};
    std::array<size_t,max_width> locks{};
    size_t lock_count=0,owner=0;
    bool cross=false;
};
U percentile(std::vector<U>& v,size_t p){if(v.empty())return 0;std::sort(v.begin(),v.end());return v[(v.size()*p+999)/1000-1];}
int main(int argc,char** argv)try{
    if(argc==2&&std::string(argv[1])=="--self-test"){
        Ring r(2);Op a,b,c;check(r.push(&a)&&r.push(&b)&&!r.push(&c)&&r.pop()==&a&&r.push(&c)&&r.pop()==&b&&r.pop()==&c&&!r.pop(),"ring wrap");
        std::cout<<"PASS ring FIFO/wrap\n";return 0;
    }
    check(argc==13,"mode workers clients groups width cross_pct hot_pct write_pct rate duration_ms pin seed");
    std::string mode=argv[1];bool direct=mode=="direct",owner=mode=="owner",hybrid=mode=="hybrid";
    size_t W=std::stoull(argv[2]),C=std::stoull(argv[3]),G=std::stoull(argv[4]),width=std::stoull(argv[5]),cross=std::stoull(argv[6]),hot=std::stoull(argv[7]),wr=std::stoull(argv[8]),rate=std::stoull(argv[9]),ms=std::stoull(argv[10]),pinned=std::stoull(argv[11]);U seed=std::stoull(argv[12]);
    check((direct||owner||hybrid||mode=="routed")&&W>=1&&W<=32&&C>=1&&C<=32&&G>=2&&G<=262144&&G%2==0&&(width==2||width==4||width==8)&&cross<=100&&hot<=100&&wr<=100&&rate>=W+C&&rate<=100000000&&ms>=1&&ms<=60000&&pinned<=1,"bounds");
    check((!cross||W>1)&&(!owner||!cross),"cross requires multiple owners; lock-free owner local only");
    U offered=U(rate)*ms/1000;size_t T=W+C,N=direct?T:C;
    check(offered>=T&&offered<=5000000,"trace budget");
    auto allowed=cpus();check(!pinned||T<=allowed.size(),"not enough CPUs");
    // Disjoint fixed transaction groups. Even groups local, odd groups cross.
    // Allocate rows on actual owning shard; first touch by owner at the barrier.
    std::vector<size_t> counts(W),offsets(W);
    auto shard=[&](size_t g,size_t i){return (g/2+(g%2&&W>1?i:0))%W;};
    for(size_t g=0;g<G;++g)for(size_t i=0;i<width;++i)++counts[shard(g,i)];
    std::vector<std::unique_ptr<Row[]>> rows(W);
    for(size_t w=0;w<W;++w)rows[w].reset(new Row[counts[w]]);
    std::vector<Group> groups(G);
    for(size_t g=0;g<G;++g){auto& a=groups[g];a.owner=shard(g,0);a.cross=g%2&&W>1;
        for(size_t i=0;i<width;++i){auto w=shard(g,i);a.rows[i]=&rows[w][offsets[w]++];a.locks[i]=(g*width+i)%stripes;}
        for(size_t i=1;i<width;++i)for(size_t j=i;j>0&&a.locks[j]<a.locks[j-1];--j)std::swap(a.locks[j],a.locks[j-1]);
        a.lock_count=std::unique(a.locks.begin(),a.locks.begin()+width)-a.locks.begin();
    }
    auto locks=std::make_unique<Stripe[]>(stripes);
    std::vector<std::unique_ptr<Ring>> rings;
    if(!direct)for(size_t i=0;i<W*C;++i)rings.emplace_back(std::make_unique<Ring>(64));
    std::vector<std::vector<Op>> traces(N);std::mt19937_64 rng(seed);
    U digest=14695981039346656037ULL,cross_offered=0;
    for(U i=0;i<offered;++i){
        auto r=rng(),k=rng(),h=rng(),v=rng();bool x=r%100<cross;
        size_t g=2*(h%100<hot?0:k%(G/2))+x;
        Op op;op.group=g;op.write=v%100<wr;op.due=i*1000000000ULL/rate;
        for(U z:{U(g),U(op.write),op.due}){digest^=z;digest*=1099511628211ULL;}
        cross_offered+=x;traces[i%N].push_back(op);
    }
    std::atomic<bool> bad=false,done=false;U start=0,cpu_start=0;
    std::barrier gate(static_cast<std::ptrdiff_t>(T),[&]() noexcept{cpu_start=cpu_ns();start=ns()+1000000;});
    auto init=[&](size_t w){for(size_t i=0;i<counts[w];++i)rows[w][i].version=0;};
    auto execute=[&](Op& op){
        auto& g=groups[op.group];
        // All locking paths acquire unique stripes in globally sorted order.
        std::array<std::unique_lock<std::mutex>,max_width> held;
        if(!owner)for(size_t i=0;i<g.lock_count;++i)held[i]=std::unique_lock<std::mutex>(locks[g.locks[i]].lock);
        U v=g.rows[0]->version;
        for(size_t i=1;i<width;++i)if(g.rows[i]->version!=v)bad.store(true,std::memory_order_relaxed);
        if(op.write){++v;for(size_t i=0;i<width;++i)g.rows[i]->version=v;}
        op.reply=v;
        // Publication time is inside the lock, so it bounds the linearization.
        op.finish=ns();
    };
    std::vector<std::thread> workers,producers;
    if(!direct)for(size_t w=0;w<W;++w)workers.emplace_back([&,w]{
        if(pinned)pin(allowed[w]);
        init(w);gate.arrive_and_wait();
        size_t cursor=0;
        while(true){
            bool final=done.load(std::memory_order_acquire),found=false;
            for(size_t j=0;j<C;++j){auto c=(cursor+j)%C;if(auto* op=rings[c*W+w]->pop()){found=true;execute(*op);}}
            cursor=(cursor+1)%C;
            if(!found){if(final)break;std::this_thread::yield();}
        }
    });
    for(size_t c=0;c<N;++c)producers.emplace_back([&,c]{
        if(pinned)pin(allowed[direct?c:W+c]);
        if(direct&&c<W)init(c);
        gate.arrive_and_wait();
        for(auto& op:traces[c]){
            while(ns()<start+op.due)std::this_thread::yield();
            op.attempt=ns();
            if(direct||(hybrid&&groups[op.group].cross))execute(op);
            else if(!rings[c*W+groups[op.group].owner]->push(&op))op.rejected=true;
        }
    });
    for(auto& t:producers)t.join();
    done.store(true,std::memory_order_release);
    for(auto& t:workers)t.join();
    U cpu_end=cpu_ns();check(!bad.load(),"partial multi-row snapshot");
    std::vector<U> expected(G),lat,local_lat,cross_lat,lag;
    std::vector<Op*> accepted;
    U rejected=0,completed=0,in_window=0,cross_completed=0,last=start+ms*1000000ULL;
    for(auto& trace:traces)for(auto& op:trace){
        U due=start+op.due;check(op.attempt>=due,"early attempt");lag.push_back(op.attempt-due);
        if(op.rejected){check(!op.finish,"rejected completed");++rejected;continue;}
        check(op.finish>=op.attempt&&op.finish>0,"lost accepted");++completed;expected[op.group]+=op.write;accepted.push_back(&op);
        in_window+=op.finish<=start+ms*1000000ULL;last=std::max(last,op.finish);
        U l=op.finish-due;lat.push_back(l);
        if(groups[op.group].cross){++cross_completed;cross_lat.push_back(l);}else local_lat.push_back(l);
    }
    check(completed+rejected==offered,"accounting");
    for(size_t g=0;g<G;++g)for(size_t i=0;i<width;++i)check(groups[g].rows[i]->version==expected[g],"final row oracle");
    // Exact per-group linearizability: one write per version, reads observe
    // valid versions, and the proposed version order respects real time.
    std::sort(accepted.begin(),accepted.end(),[](auto* a,auto* b){if(a->group!=b->group)return a->group<b->group;if(a->reply!=b->reply)return a->reply<b->reply;return a->write>b->write;});
    size_t pos=0;
    while(pos<accepted.size()){
        size_t g=accepted[pos]->group;U version=0,prior=0;
        while(pos<accepted.size()&&accepted[pos]->group==g){
            U v=accepted[pos]->reply;bool write=accepted[pos]->write;
            check(write?v==++version:v==version,"version history");
            U min_finish=std::numeric_limits<U>::max(),max_attempt=0,count=0;
            do{auto* op=accepted[pos++];min_finish=std::min(min_finish,op->finish);max_attempt=std::max(max_attempt,op->attempt);++count;}while(pos<accepted.size()&&accepted[pos]->group==g&&accepted[pos]->reply==v&&accepted[pos]->write==write);
            check((!write||count==1)&&prior<=min_finish,"history order");prior=std::max(prior,max_attempt);
        }
        check(version==expected[g],"history final");
    }
    std::cout<<offered<<','<<completed<<','<<rejected<<','<<in_window<<','<<cross_offered<<','<<cross_completed<<','<<double(completed)*1e9/double(last-start)<<','<<double(in_window)*1000/ms<<','<<percentile(lat,990)<<','<<percentile(local_lat,990)<<','<<percentile(cross_lat,990)<<','<<percentile(lag,990)<<','<<last-start-ms*1000000ULL<<','<<(completed?double(cpu_end-cpu_start)/completed:0)<<','<<digest<<'\n';
    return 0;
}catch(const std::exception& e){std::cerr<<"FAIL "<<e.what()<<'\n';return 1;}
