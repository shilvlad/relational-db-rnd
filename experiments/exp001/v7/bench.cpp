// EXP-001 v7: independent routing/CC controls and witness-free history validation.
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
constexpr size_t stripes=4096,max_width=8;
struct alignas(64) Row{U value;};
struct alignas(64) Stripe{std::mutex lock;};
struct alignas(64) Score{std::atomic<int> value{0};};
struct Op{
    std::array<size_t,max_width> keys{},locks{};
    std::array<U,max_width> observed{};
    size_t lock_count=0,owner=0;
    bool write=false,cross=false,rejected=false,conflict=false,routed=false,occ=false;
    unsigned mismatch=0;
    U ordinal=0,due=0,attempt=0,finish=0,ticket=0;
};
struct alignas(64) Cursor{std::atomic<size_t> v{0};};
class Ring{
    std::vector<Op*> slots;Cursor head,tail;
public:
    explicit Ring(size_t n):slots(n){}
    size_t pending()const{return head.v.load(std::memory_order_relaxed)-tail.v.load(std::memory_order_acquire);}
    bool push(Op* p){auto h=head.v.load(std::memory_order_relaxed),t=tail.v.load(std::memory_order_acquire);if(h-t==slots.size())return false;slots[h%slots.size()]=p;head.v.store(h+1,std::memory_order_release);return true;}
    Op* pop(){auto t=tail.v.load(std::memory_order_relaxed),h=head.v.load(std::memory_order_acquire);if(t==h)return nullptr;auto p=slots[t%slots.size()];tail.v.store(t+1,std::memory_order_release);return p;}
};
void learn(Score& s,bool conflict){
    int old=s.value.load(std::memory_order_relaxed);
    while(!s.value.compare_exchange_weak(old,std::clamp(old+(conflict?4:-1),0,16),std::memory_order_relaxed)){}
}
// Reconstruct read/write dependencies from observed per-key versions.
// Readers of v follow writer v-1 and precede writer v. Writers are unique
// at each version. Topological traversal propagates earliest possible
// serialization times, enforcing each operation's real-time interval.
void validate_graph(const std::vector<Op*>& committed,size_t width,std::vector<U>& expected){
    struct Event{size_t key,id;U version;bool write;};
    struct Edge{size_t to,next;};
    constexpr size_t nil=std::numeric_limits<size_t>::max();
    size_t n=committed.size();
    std::vector<Event> ev;ev.reserve(n*width);
    for(size_t id=0;id<n;++id){auto& op=*committed[id];for(size_t j=0;j<width;++j)ev.push_back({op.keys[j],id,op.observed[j],op.write});}
    std::sort(ev.begin(),ev.end(),[](const Event& a,const Event& b){
        if(a.key!=b.key)return a.key<b.key;
        if(a.version!=b.version)return a.version<b.version;
        return a.write<b.write;
    });
    std::vector<size_t> head(n,nil),degree(n);std::vector<Edge> edges;edges.reserve(ev.size()*2);
    auto edge=[&](size_t a,size_t b){if(a==nil)return;check(a!=b,"self dependency");edges.push_back({b,head[a]});head[a]=edges.size()-1;++degree[b];};
    size_t pos=0;
    while(pos<ev.size()){
        size_t key=ev[pos].key,previous=nil;U version=0;
        while(pos<ev.size()&&ev[pos].key==key){
            size_t begin=pos;check(ev[pos].version==version,"version gap");
            while(pos<ev.size()&&ev[pos].key==key&&ev[pos].version==version&&!ev[pos].write){edge(previous,ev[pos].id);++pos;}
            if(pos<ev.size()&&ev[pos].key==key&&ev[pos].version==version){
                auto id=ev[pos++].id;edge(previous,id);
                for(size_t i=begin;i+1<pos;++i)edge(ev[i].id,id);
                previous=id;++version;
                check(pos==ev.size()||ev[pos].key!=key||ev[pos].version!=version-1,"duplicate version writer");
            }else check(pos==ev.size()||ev[pos].key!=key,"read of uncommitted version");
        }
        expected[key]=version;
    }
    std::vector<U> earliest(n);std::vector<size_t> ready;ready.reserve(n);
    for(size_t i=0;i<n;++i){earliest[i]=committed[i]->attempt;if(!degree[i])ready.push_back(i);}
    for(size_t i=0;i<ready.size();++i){
        auto a=ready[i];check(earliest[a]<=committed[a]->finish,"real-time dependency");
        for(size_t e=head[a];e!=nil;e=edges[e].next){
            auto b=edges[e].to;earliest[b]=std::max(earliest[b],earliest[a]);if(!--degree[b])ready.push_back(b);
        }
    }
    check(ready.size()==n,"serialization cycle");
}
U pct(std::vector<U> v,size_t p){if(v.empty())return 0;std::sort(v.begin(),v.end());return v[(v.size()*p+999)/1000-1];}
int main(int argc,char** argv)try{
    if(argc==2&&std::string(argv[1])=="--self-test"){
        Ring r(2);Op a,b,c;check(r.push(&a)&&r.push(&b)&&r.pending()==2&&!r.push(&c)&&r.pop()==&a&&r.push(&c)&&r.pop()==&b&&r.pop()==&c&&!r.pop()&&!r.pending(),"ring wrap");
        Score s;for(int i=0;i<20;++i)learn(s,true);check(s.value==16,"score upper");for(int i=0;i<20;++i)learn(s,false);check(s.value==0,"score lower");
        // Two writers observing one another's future versions -> cycle.
        Op x,y;x.write=y.write=true;x.keys={0,1};y.keys={0,1};x.observed={0,1};y.observed={1,0};x.finish=y.finish=10;
        std::vector<U> expected(2);bool caught=false;try{validate_graph({&x,&y},2,expected);}catch(const std::runtime_error&){caught=true;}check(caught,"cycle accepted");
        y.observed={1,1};x.observed={0,0};validate_graph({&x,&y},2,expected);check(expected==std::vector<U>{2,2},"graph valid");
        x.attempt=8;y.finish=5;caught=false;try{validate_graph({&x,&y},2,expected);}catch(const std::runtime_error&){caught=true;}check(caught,"real-time violation accepted");
        std::cout<<"PASS ring, score and graph positive/negative controls\n";return 0;
    }
    check(argc==16,"mode workers clients keys width cross_pct hot_pct write_pct rate duration_ms capacity pin seed switch_pct witness");
    std::string mode=argv[1];bool cc_only=mode=="key_cc",route_only=mode=="queue_lock",key_adapt=mode=="key_adaptive";
    bool direct=mode=="direct_lock"||mode=="direct_occ"||cc_only,adaptive=mode=="adaptive"||key_adapt,fixed_occ=mode=="direct_occ"||mode=="routed_occ";
    size_t witness=std::stoull(argv[15]);check(witness<=1,"witness");
    size_t W=std::stoull(argv[2]),C=std::stoull(argv[3]),K=std::stoull(argv[4]),width=std::stoull(argv[5]),cross=std::stoull(argv[6]),hot=std::stoull(argv[7]),wr=std::stoull(argv[8]),rate=std::stoull(argv[9]),ms=std::stoull(argv[10]),cap=std::stoull(argv[11]),pinned=std::stoull(argv[12]);U seed=std::stoull(argv[13]);size_t switch_pct=std::stoull(argv[14]);
    check((direct||adaptive||route_only||mode=="routed_lock"||mode=="routed_occ")&&W>=1&&W<=32&&C>=1&&C<=32&&K<=1048576&&K%W==0&&(width==2||width==4||width==8)&&K/W>=width&&cross<=100&&(!cross||W>1)&&hot<=100&&wr<=100&&rate>=W+C&&rate<=100000000&&ms>=1&&ms<=60000&&cap>=2&&cap<=4096&&pinned<=1&&switch_pct<=100,"bounds");
    U offered=U(rate)*ms/1000;size_t T=W+C,N=direct?T:C;
    check(offered>=T&&offered<=500000,"trace budget");
    auto allowed=cpus();check(!pinned||T<=allowed.size(),"not enough CPUs");
    std::vector<std::unique_ptr<Row[]>> rows(W);
    for(auto& shard:rows)shard.reset(new Row[K/W]);
    auto row=[&](size_t k)->Row&{return rows[k%W][k/W];};
    auto locks=std::make_unique<Stripe[]>(stripes);
    auto scores=std::make_unique<Score[]>(W);
    auto key_scores=std::make_unique<Score[]>(K);
    auto choose_occ=[&](const Op& op){if(op.ordinal%17==0)return true;for(size_t i=0;i<width;++i)if(key_scores[op.keys[i]].value.load(std::memory_order_relaxed)>=4)return false;return true;};
    std::vector<std::unique_ptr<Ring>> rings;
    if(!direct)for(size_t i=0;i<W*C;++i)rings.emplace_back(std::make_unique<Ring>(cap));
    std::vector<std::vector<Op>> traces(N);std::mt19937_64 rng(seed);
    U digest=14695981039346656037ULL,cross_offered=0,write_offered=0;
    for(U i=0;i<offered;++i){
        Op op;op.ordinal=i;op.cross=rng()%100<cross;
        // Optional mid-run contention shift: switch_pct is the second-half
        // hot-key probability, 0..100. Same trace in every execution mode.
        size_t hp=i<offered/2?hot:switch_pct;
        bool h=rng()%100<hp;
        op.owner=h?0:rng()%W;op.keys[0]=h?0:op.owner+W*(rng()%(K/W));
        for(size_t j=1;j<width;++j){
            size_t key;
            do{
                if(!op.cross)key=op.owner+W*(rng()%(K/W));
                else if(j==1)key=(op.owner+1+rng()%(W-1))%W+W*(rng()%(K/W));
                else key=rng()%K;
            }while(std::find(op.keys.begin(),op.keys.begin()+j,key)!=op.keys.begin()+j);
            op.keys[j]=key;
        }
        for(size_t j=0;j<width;++j)op.locks[j]=op.keys[j]%stripes;
        for(size_t j=1;j<width;++j)for(size_t k=j;k>0&&op.locks[k]<op.locks[k-1];--k)std::swap(op.locks[k],op.locks[k-1]);
        op.lock_count=std::unique(op.locks.begin(),op.locks.begin()+width)-op.locks.begin();
        op.write=rng()%100<wr;op.due=i*1000000000ULL/rate;
        for(size_t j=0;j<width;++j){digest^=op.keys[j];digest*=1099511628211ULL;}
        for(U z:{U(op.write),U(op.cross),op.due}){digest^=z;digest*=1099511628211ULL;}
        cross_offered+=op.cross;write_offered+=op.write;traces[i%N].push_back(op);
    }
    std::atomic<bool> done=false;std::atomic<U> sequence=0;
    U start=0,cpu_start=0;
    std::barrier gate(static_cast<std::ptrdiff_t>(T),[&]() noexcept{cpu_start=cpu_ns();start=ns()+1000000;});
    auto init=[&](size_t w){for(size_t i=0;i<K/W;++i)rows[w][i].value=0;};
    auto execute=[&](Op& op){
        // Optimistic snapshot: read each row under its stripe, release it.
        // Monotonic value doubles as version; all reads revalidated under
        // the complete sorted lock set, including read-only transactions.
        if(op.occ)for(size_t i=0;i<width;++i){
            std::lock_guard g(locks[op.keys[i]%stripes].lock);
            op.observed[i]=row(op.keys[i]).value;
        }
        {
            std::array<std::unique_lock<std::mutex>,max_width> held;
            for(size_t i=0;i<op.lock_count;++i)held[i]=std::unique_lock<std::mutex>(locks[op.locks[i]].lock);
            for(size_t i=0;i<width;++i){
                U v=row(op.keys[i]).value;
                if(op.occ){if(v!=op.observed[i]){op.conflict=true;op.mismatch|=1u<<i;}}
                else op.observed[i]=v;
            }
            if(!op.conflict){
                // Common instrumentation: serial-order witness, including
                // read-only tx. Taken with all keys locked in every mode.
                if(witness)op.ticket=sequence.fetch_add(1,std::memory_order_relaxed)+1;
                if(op.write)for(size_t i=0;i<width;++i)++row(op.keys[i]).value;
            }
        }
        if(mode=="adaptive"&&op.occ)learn(scores[op.owner],op.conflict);
        if((cc_only||key_adapt)&&op.occ)for(size_t i=0;i<width;++i){if(!op.conflict)learn(key_scores[op.keys[i]],false);else if(op.mismatch&(1u<<i))learn(key_scores[op.keys[i]],true);}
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
            if(direct){op.occ=cc_only?choose_occ(op):fixed_occ;execute(op);continue;}
            auto& q=*rings[c*W+op.owner];
            if(adaptive||route_only){
                bool probe=(op.ordinal%17)==0;
                op.occ=route_only?false:key_adapt?choose_occ(op):probe||scores[op.owner].value.load(std::memory_order_relaxed)<4;
                // Low conflict/probes: direct OCC. High conflict: local
                // pessimistic execution routed if queue has headroom.
                // Cross transactions or congested queues use direct locks.
                if(!op.occ&&!op.cross&&q.pending()<cap/2){
                    op.routed=true;
                    if(q.push(&op))continue;
                    op.routed=false;
                }
                execute(op);
            }else{
                op.occ=fixed_occ;op.routed=true;
                if(!q.push(&op))op.rejected=true;
            }
        }
    });
    for(auto& t:producers)t.join();
    done.store(true,std::memory_order_release);
    for(auto& t:workers)t.join();
    U cpu_end=cpu_ns();
    std::vector<U> expected(K),lat,local_lat,cross_lat,lag,success_lat,conflict_lat;
    std::vector<Op*> committed;
    U rejected=0,aborted=0,success=0,in_window=0,cross_success=0,last=start+ms*1000000ULL,writes=0,routed=0,occ=0,occ_aborts=0,first_routed=0,second_routed=0,first_aborted=0,second_aborted=0;
    for(auto& trace:traces)for(auto& op:trace){
        U due=start+op.due;check(op.attempt>=due,"early attempt");lag.push_back(op.attempt-due);
        if(op.rejected){check(!op.finish&&!op.ticket,"rejected completed");++rejected;continue;}
        check(op.finish>=op.attempt&&op.finish>0,"lost accepted");
        routed+=op.routed;occ+=op.occ;
        if(op.routed){if(op.ordinal<offered/2)++first_routed;else ++second_routed;}
        U l=op.finish-due;lat.push_back(l);last=std::max(last,op.finish);
        if(op.conflict){check(op.occ&&!op.ticket,"invalid abort");++aborted;++occ_aborts;conflict_lat.push_back(l);if(op.ordinal<offered/2)++first_aborted;else ++second_aborted;continue;}
        check(witness?op.ticket>0:op.ticket==0,"commit witness");++success;writes+=op.write;
        in_window+=op.finish<=start+ms*1000000ULL;
        success_lat.push_back(l);committed.push_back(&op);
        if(op.cross){++cross_success;cross_lat.push_back(l);}else local_lat.push_back(l);
    }
    check(success+aborted+rejected==offered&&sequence==(witness?success:0),"accounting");
    // Replay the committed history in the witnessed serial order. Verify
    // every read value (not merely final sum), and no effect from aborted tx.
    if(witness){
    std::sort(committed.begin(),committed.end(),[](auto* a,auto* b){return a->ticket<b->ticket;});
    U prior=0,ticket=0;
    for(auto* op:committed){
        check(op->ticket==++ticket&&prior<=op->finish,"serial witness / real time");
        prior=std::max(prior,op->attempt);
        for(size_t i=0;i<width;++i)check(op->observed[i]==expected[op->keys[i]],"serial read oracle");
        if(op->write)for(size_t i=0;i<width;++i)++expected[op->keys[i]];
    }
    }else validate_graph(committed,width,expected);
    for(size_t k=0;k<K;++k)check(row(k).value==expected[k],"final state oracle");
    check(occ_aborts==aborted&&routed+rejected<=offered,"path accounting");
    std::cout<<offered<<','<<success<<','<<aborted<<','<<rejected<<','<<in_window<<','<<cross_offered<<','<<cross_success<<','<<write_offered<<','<<writes<<','<<routed<<','<<occ<<','<<first_routed<<','<<second_routed<<','<<first_aborted<<','<<second_aborted<<','<<double(success)*1e9/double(last-start)<<','<<double(in_window)*1000/ms<<','<<pct(lat,990)<<','<<pct(success_lat,990)<<','<<pct(conflict_lat,990)<<','<<pct(local_lat,990)<<','<<pct(cross_lat,990)<<','<<pct(lag,990)<<','<<last-start-ms*1000000ULL<<','<<(success?double(cpu_end-cpu_start)/success:0)<<','<<digest<<'\n';
    return 0;
}catch(const std::exception& e){std::cerr<<"FAIL "<<e.what()<<'\n';return 1;}
