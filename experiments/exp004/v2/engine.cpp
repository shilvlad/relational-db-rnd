// EXP-004 v2: integrated durable hybrid MVCC (Linux).
#include <algorithm>
#include <array>
#include <atomic>
#include <barrier>
#include <cerrno>
#include <chrono>
#include <condition_variable>
#include <cstdint>
#include <cstring>
#include <cstdlib>
#include <memory>
#include <deque>
#include <filesystem>
#include <iostream>
#include <mutex>
#include <random>
#include <stdexcept>
#include <string>
#include <thread>
#include <unordered_set>
#include <map>
#include <shared_mutex>
#include <sys/file.h>
#include <signal.h>
#include <vector>
#include <utility>
#include <fcntl.h>
#include <unistd.h>
#include <sys/stat.h>
using U=uint64_t;
using Sz=size_t;
using Clock=std::chrono::steady_clock;
constexpr U initial=1000000000;
constexpr uint32_t header_magic=0x314c4157,record_magic=0x31584e54;
constexpr Sz header_size=32,record_size=48;
using Header=std::array<uint8_t,header_size>;
using Record=std::array<uint8_t,record_size>;
void check(bool b,const char* msg){if(!b)throw std::runtime_error(msg);}
[[noreturn]] void io_error(const char* msg){throw std::runtime_error(std::string(msg)+": "+std::strerror(errno));}
U ns(){return std::chrono::duration_cast<std::chrono::nanoseconds>(Clock::now().time_since_epoch()).count();}
U pct(std::vector<U> v,Sz p){if(v.empty())return 0;std::sort(v.begin(),v.end());return v[(v.size()*p+999)/1000-1];}
template<class A>void put(A& a,Sz off,U x,Sz n){for(Sz i=0;i<n;++i)a[off+i]=uint8_t(x>>(8*i));}
template<class A>U get(const A& a,Sz off,Sz n){U x=0;for(Sz i=0;i<n;++i)x|=U(a[off+i])<<(8*i);return x;}
uint32_t crc32c(const uint8_t* p,Sz n){
    uint32_t c=~uint32_t(0);
    for(Sz i=0;i<n;++i){c^=p[i];for(int j=0;j<8;++j)c=(c>>1)^(0x82f63b78U&uint32_t(0-(c&1)));}
    return ~c;
}
Header header(Sz keys){
    Header h{};put(h,0,header_magic,4);put(h,4,1,4);put(h,8,keys,8);put(h,16,initial,8);put(h,28,crc32c(h.data(),28),4);return h;
}
Record record(U lsn,U id,Sz a,Sz b){
    Record r{};put(r,0,record_magic,4);put(r,4,1,4);put(r,8,lsn,8);put(r,16,id,8);put(r,24,a,8);put(r,32,b,8);put(r,40,1,4);put(r,44,crc32c(r.data(),44),4);return r;
}
struct FD{
    int fd;
    explicit FD(int x):fd(x){if(fd<0)io_error("open");}
    FD(const FD&)=delete;FD& operator=(const FD&)=delete;
    ~FD(){if(fd>=0)::close(fd);}
    void close_checked(){int x=fd;fd=-1;if(::close(x))io_error("close");}
};
void write_all(int fd,const uint8_t* p,Sz n){
    while(n){ssize_t k=::write(fd,p,n);if(k<0){if(errno==EINTR)continue;io_error("write");}check(k!=0,"zero write");p+=k;n-=Sz(k);}
}
Sz read_some(int fd,uint8_t* p,Sz n){
    Sz total=0;while(total<n){ssize_t k=::read(fd,p+total,n-total);if(k<0){if(errno==EINTR)continue;io_error("read");}if(!k)break;total+=Sz(k);}return total;
}
void sync_fd(int fd){while(::fsync(fd)){if(errno==EINTR)continue;io_error("fsync");}}

constexpr uint32_t db_magic=0x32424452,tx_magic=0x32584e54;
constexpr Sz tx_size=64;
using Tx=std::array<uint8_t,tx_size>;
void sync_dir(const std::filesystem::path& path){FD d(::open(path.c_str(),O_RDONLY|O_DIRECTORY|O_CLOEXEC));sync_fd(d.fd);}
void fault(const char* stage){
    const char* s=std::getenv("RDB_FAULT");
    if(s&&std::string(s)==stage){auto msg=std::string("FAULT ")+stage+"\n";write_all(STDOUT_FILENO,reinterpret_cast<const uint8_t*>(msg.data()),msg.size());for(;;)::pause();}
}
struct State{U lsn=0,base=0;std::vector<U> balances;Sz tail=0;};
std::vector<uint8_t> image(U lsn,const std::vector<U>& vals){
    std::vector<uint8_t> b(32+8*vals.size()+4);
    put(b,0,db_magic,4);put(b,4,2,4);put(b,8,vals.size(),8);put(b,16,lsn,8);put(b,24,initial,8);
    for(Sz k=0;k<vals.size();++k)put(b,32+8*k,vals[k],8);
    put(b,b.size()-4,crc32c(b.data(),b.size()-4),4);return b;
}
Tx tx_record(U lsn,Sz a,U av,Sz b,U bv){
    Tx r{};put(r,0,tx_magic,4);put(r,4,2,4);put(r,8,lsn,8);put(r,16,a,8);put(r,24,av,8);put(r,32,b,8);put(r,40,bv,8);
    put(r,60,crc32c(r.data(),60),4);return r;
}
State load(const std::filesystem::path& path){
    FD f(::open(path.c_str(),O_RDONLY|O_CLOEXEC));
    Header h{};check(read_some(f.fd,h.data(),h.size())==h.size(),"incomplete image header");
    U keys=get(h,8,8);check(get(h,0,4)==db_magic&&get(h,4,4)==2&&keys>=2&&keys<=65536&&keys%2==0&&get(h,24,8)==initial,"invalid image header");
    std::vector<uint8_t> bytes(32+keys*8+4);std::copy(h.begin(),h.end(),bytes.begin());
    check(read_some(f.fd,bytes.data()+32,bytes.size()-32)==bytes.size()-32,"incomplete checkpoint");
    check(get(bytes,bytes.size()-4,4)==crc32c(bytes.data(),bytes.size()-4),"checkpoint CRC");
    State s;s.lsn=s.base=get(h,16,8);s.balances.resize(keys);
    for(Sz k=0;k<keys;++k)s.balances[k]=get(bytes,32+8*k,8);
    for(Sz k=0;k<keys;k+=2)check(s.balances[k]<=2*initial&&s.balances[k+1]==2*initial-s.balances[k],"checkpoint pair invariant");
    while(true){
        Tx r{};Sz n=read_some(f.fd,r.data(),r.size());
        if(n<r.size()){s.tail=n;break;}
        check(get(r,0,4)==tx_magic&&get(r,4,4)==2&&get(r,48,8)==0&&get(r,56,4)==0&&get(r,60,4)==crc32c(r.data(),60),"WAL CRC/format");
        check(s.lsn!=UINT64_MAX&&get(r,8,8)==s.lsn+1,"WAL LSN");
        U a=get(r,16,8),av=get(r,24,8),b=get(r,32,8),bv=get(r,40,8);
        check(a<keys&&b<keys&&(a^1)==b&&s.balances[a]>0&&av==s.balances[a]-1&&bv==s.balances[b]+1,"WAL transfer");
        s.balances[a]=av;s.balances[b]=bv;++s.lsn;
    }
    return s;
}
U digest(const std::vector<U>& vals){U h=1469598103934665603ULL;for(U v:vals)h=(h^v)*1099511628211ULL;return h;}
struct Version{U ts;std::array<U,32> row;};
struct Delta{U ts,old;};
struct Cell{
    Version current;
    Sz since=0;
    std::deque<Delta> history;
    std::deque<Version> checkpoints;
    Cell(Sz key,U value,U ts):current{ts,{}}{
        current.row[0]=value;for(Sz i=1;i<32;++i)current.row[i]=key*131+i;
    }
    U read(U ts)const{
        if(ts>=current.ts)return current.row[0];
        auto cp=std::lower_bound(checkpoints.begin(),checkpoints.end(),ts,[](const Version& v,U t){return v.ts<t;});
        const auto& base=cp==checkpoints.end()?current:*cp;
        U val=base.row[0];auto i=std::upper_bound(history.begin(),history.end(),base.ts,[](U t,const Delta& d){return t<d.ts;});
        Sz steps=0;
        while(i!=history.begin()){auto prev=std::prev(i);if(prev->ts<=ts)break;val=prev->old;i=prev;++steps;}
        check(steps<=32,"replay bound");return val;
    }
    void install(U ts,U val){
        history.push_back({ts,current.row[0]});current.ts=ts;current.row[0]=val;
        if(++since==32){checkpoints.push_back(current);since=0;}
    }
    void gc(U h){
        while(!history.empty()&&history.front().ts<=h)history.pop_front();
        while(!checkpoints.empty()&&checkpoints.front().ts<=h)checkpoints.pop_front();
    }
    U bytes()const{return sizeof(Version)+history.size()*sizeof(Delta)+checkpoints.size()*sizeof(Version);}
};
struct Request{U snapshot;Sz a,b;U av,bv;bool done=false;U lsn=0;};
class Engine{
    std::filesystem::path dir,path,temp;
    FD lockfile;
    std::unique_ptr<FD> file;
    std::vector<Cell> rows;
    mutable std::shared_mutex state;
    U published=0,base=0;
    std::map<U,Sz> active;
    std::mutex queue_mutex;
    std::condition_variable work,ack;
    std::deque<Request*> queue;
    bool stop=false;
    const Sz batch_limit,wait_us,checkpoint_every;
    std::thread writer;
    U flushes=0,checkpoints=0,largest=0;
    void release(U ts){std::unique_lock l(state);auto i=active.find(ts);check(i!=active.end(),"snapshot release");if(!--i->second)active.erase(i);}
    void gc_locked(){
        U h=active.empty()?published:active.begin()->first;
        for(auto& row:rows)row.gc(h);
    }
    void replace_image(U ts,const std::vector<U>& vals,bool inject){
        // Single writer owns the file; checkpoint never overlaps append.
        if(::unlink(temp.c_str())&&errno!=ENOENT)io_error("unlink stale temp");
        FD next(::open(temp.c_str(),O_WRONLY|O_CREAT|O_EXCL|O_CLOEXEC,0600));
        auto bytes=image(ts,vals);
        write_all(next.fd,bytes.data(),bytes.size());
        if(inject)fault("checkpoint-written");
        sync_fd(next.fd);
        if(inject)fault("checkpoint-synced");
        if(::rename(temp.c_str(),path.c_str()))io_error("rename checkpoint");
        if(inject)fault("checkpoint-renamed");
        sync_dir(dir);
        if(inject)fault("checkpoint-dir-synced");
        file=std::make_unique<FD>(::open(path.c_str(),O_WRONLY|O_APPEND|O_CLOEXEC));
        base=ts;
    }
    void checkpoint(){
        std::vector<U> vals;
        U ts;
        {std::shared_lock l(state);ts=published;for(auto& r:rows)vals.push_back(r.current.row[0]);}
        replace_image(ts,vals,true);++checkpoints;
    }
    void loop(){
        std::vector<Request*> batch,accepted;
        std::vector<uint8_t> bytes;
        for(;;){
            {
                std::unique_lock l(queue_mutex);work.wait(l,[&]{return stop||!queue.empty();});
                if(queue.empty())break;
                if(wait_us&&queue.size()<batch_limit&&!stop)work.wait_until(l,Clock::now()+std::chrono::microseconds(wait_us),[&]{return stop||queue.size()>=batch_limit;});
                batch.clear();while(!queue.empty()&&batch.size()<batch_limit){batch.push_back(queue.front());queue.pop_front();}
            }
            accepted.clear();bytes.clear();
            U next;
            std::unordered_set<Sz> touched;
            {
                std::shared_lock l(state);next=published;
                for(auto* r:batch){
                    if(rows[r->a].current.ts>r->snapshot||rows[r->b].current.ts>r->snapshot||touched.contains(r->a)||touched.contains(r->b))continue;
                    check(rows[r->a].current.row[0]>0&&r->av==rows[r->a].current.row[0]-1&&r->bv==rows[r->b].current.row[0]+1,"transfer values");
                    check(next!=UINT64_MAX,"LSN exhausted");
                    r->lsn=++next;touched.insert(r->a);touched.insert(r->b);accepted.push_back(r);
                    auto rec=tx_record(r->lsn,r->a,r->av,r->b,r->bv);bytes.insert(bytes.end(),rec.begin(),rec.end());
                }
            }
            if(!accepted.empty()){
                fault("before-wal");
                if(const char* s=std::getenv("RDB_FAULT");s&&std::string(s)=="partial-wal"){write_all(file->fd,bytes.data(),17);fault("partial-wal");}
                write_all(file->fd,bytes.data(),bytes.size());fault("wal-written");
                if(const char* s=std::getenv("RDB_FAULT");s&&std::string(s)=="sync-error"){errno=EIO;io_error("injected fsync");}
                sync_fd(file->fd);++flushes;largest=std::max<U>(largest,accepted.size());
                fault("wal-synced");
                {
                    std::unique_lock l(state);
                    for(auto* r:accepted){rows[r->a].install(r->lsn,r->av);rows[r->b].install(r->lsn,r->bv);}
                    published=next;
                }
                fault("published");
            }
            {std::lock_guard l(queue_mutex);for(auto* r:batch)r->done=true;}ack.notify_all();
            // The clients may already hold new snapshots; checkpoint contains
            // latest durable state only, in-process snapshot history is retained.
            if(checkpoint_every&&published-base>=checkpoint_every)checkpoint();
            {std::unique_lock l(state);gc_locked();}
        }
    }
public:
    class Snapshot{
        friend class Engine;
        Engine* owner;U timestamp;
        Snapshot(Engine* e,U t):owner(e),timestamp(t){}
    public:
        Snapshot(const Snapshot&)=delete;Snapshot& operator=(const Snapshot&)=delete;
        Snapshot(Snapshot&&)=delete;Snapshot& operator=(Snapshot&&)=delete;
        ~Snapshot(){owner->release(timestamp);}
        U ts()const{return timestamp;}
    };
    Engine(const std::filesystem::path& d,Sz keys,Sz batch,Sz delay,Sz cp):
        dir(d),path(d/"data.rdb"),temp(d/"checkpoint.tmp"),
        lockfile(::open((d/"LOCK").c_str(),O_RDWR|O_CREAT|O_CLOEXEC,0600)),batch_limit(batch),wait_us(delay),checkpoint_every(cp){
        if(::flock(lockfile.fd,LOCK_EX|LOCK_NB))io_error("database lock");
        if(std::filesystem::exists(path)){
            auto s=load(path);check(s.balances.size()==keys,"key count mismatch");
            published=s.lsn;base=s.base;
            file=std::make_unique<FD>(::open(path.c_str(),O_WRONLY|O_APPEND|O_CLOEXEC));
            if(s.tail){
                U length=32+8*keys+4+(s.lsn-s.base)*tx_size;
                if(::ftruncate(file->fd,static_cast<off_t>(length)))io_error("truncate tail");
                sync_fd(file->fd);
            }
            for(Sz k=0;k<keys;++k)rows.emplace_back(k,s.balances[k],published);
            if(::unlink(temp.c_str())&&errno!=ENOENT)io_error("remove stale checkpoint");
            sync_dir(dir);
        }else{
            std::vector<U> vals(keys,initial);replace_image(0,vals,false);
            for(Sz k=0;k<keys;++k)rows.emplace_back(k,initial,0);
        }
        writer=std::thread([this]{loop();});
    }
    Snapshot begin(){std::unique_lock l(state);++active[published];return Snapshot(this,published);}
    U read(const Snapshot& s,Sz k)const{check(s.owner==this&&k<rows.size(),"invalid read");std::shared_lock l(state);return rows[k].read(s.ts());}
    U transfer(const Snapshot& s,Sz a,Sz b,U av,U bv){
        check(s.owner==this&&a<rows.size()&&b<rows.size()&&(a^1)==b,"invalid write set");
        Request r{s.ts(),a,b,av,bv};
        std::unique_lock l(queue_mutex);check(!stop,"closed");queue.push_back(&r);work.notify_one();
        ack.wait(l,[&]{return r.done;});return r.lsn;
    }
    void finish(){
        {std::lock_guard l(queue_mutex);stop=true;}work.notify_one();writer.join();
        {std::unique_lock l(state);check(active.empty(),"active snapshots at finish");gc_locked();}
        file->close_checked();
    }
    std::vector<U> values()const{std::shared_lock l(state);std::vector<U> v;for(auto& r:rows)v.push_back(r.current.row[0]);return v;}
    U lsn()const{std::shared_lock l(state);return published;}
    U retained()const{std::shared_lock l(state);U n=0;for(auto& r:rows)n+=r.bytes();return n;}
    U syncs()const{return flushes;}U rotations()const{return checkpoints;}U max_batch()const{return largest;}
};
void test(const std::filesystem::path& dir){
    {
        Engine e(dir,4,4,0,16);
        {
            auto pinned=e.begin();
            for(U i=1;i<=128;++i){
                auto s=e.begin();check(s.ts()==i-1,"test timestamp");
                check(e.transfer(s,0,1,e.read(s,0)-1,e.read(s,1)+1)==i,"test commit");
                check(e.read(pinned,0)==initial&&e.read(pinned,1)==initial,"pinned across checkpoint");
            }
            check(e.transfer(pinned,0,1,initial-1,initial+1)==0,"stale snapshot conflict");
        }
        e.finish();check(e.retained()==4*sizeof(Version)&&e.rotations()>0,"test GC/checkpoint");
    }
    {
        Engine e(dir,4,1,0,16);check(e.lsn()==128,"reopen LSN");
        {auto s=e.begin();check(e.read(s,0)==initial-128&&e.read(s,1)==initial+128,"reopen balance");
        check(e.transfer(s,0,1,initial-129,initial+129)==129,"reopen append");}
        e.finish();
    }
    auto r=load(dir/"data.rdb");check(r.lsn==129&&r.balances[0]==initial-129,"final replay");
    std::cout<<"PASS pinned snapshot across checkpoint, stale-write rejection, restart append and GC\n";
}
struct Result{U commits=0,aborts=0,reads=0;std::vector<int64_t> delta;std::vector<U> lat;};
void bench(const std::filesystem::path& dir,Sz keys,Sz writers,Sz readers,Sz ops,Sz hold,Sz hot,Sz cap,Sz delay,Sz cp,U seed){
    Engine e(dir,keys,cap,delay,cp);auto initial_vals=e.values();U first=e.lsn();
    std::vector<Result> w(writers),r(readers);for(auto& x:w)x.delta.resize(keys);
    U start=0;std::barrier gate(static_cast<std::ptrdiff_t>(writers+readers+1),[&]() noexcept{start=ns();});
    std::vector<std::thread> threads;
    for(Sz t=0;t<writers;++t)threads.emplace_back([&,t]{
        std::mt19937_64 rng(seed+t);auto& out=w[t];gate.arrive_and_wait();
        for(Sz i=0;i<ops;++i){
            auto choice=rng(),k=rng(),d=rng();Sz a=2*(choice%100<hot?0:k%(keys/2)),b=a+1;if(d&1)std::swap(a,b);
            U start_tx=ns();U lsn;
            {auto s=e.begin();lsn=e.transfer(s,a,b,e.read(s,a)-1,e.read(s,b)+1);}
            if(lsn){++out.commits;--out.delta[a];++out.delta[b];if(i%8==0)out.lat.push_back(ns()-start_tx);}else ++out.aborts;
        }
    });
    for(Sz t=0;t<readers;++t)threads.emplace_back([&,t]{
        std::mt19937_64 rng(seed+100000+t);auto& out=r[t];gate.arrive_and_wait();
        for(Sz i=0;i<ops;){auto s=e.begin();for(Sz j=0;j<hold&&i<ops;++j,++i){
            Sz a=2*(rng()%(keys/2));U begin=ns();auto av=e.read(s,a),bv=e.read(s,a+1);
            check(av+bv==2*initial,"snapshot atomicity");++out.reads;if(i%8==0)out.lat.push_back(ns()-begin);
        }}
    });
    gate.arrive_and_wait();for(auto& t:threads)t.join();U end=ns();e.finish();
    U commits=0,aborts=0,reads=0;std::vector<U> wl,rl;
    for(auto& x:w){commits+=x.commits;aborts+=x.aborts;wl.insert(wl.end(),x.lat.begin(),x.lat.end());}
    for(auto& x:r){reads+=x.reads;rl.insert(rl.end(),x.lat.begin(),x.lat.end());}
    auto recovered=load(dir/"data.rdb");auto vals=e.values();
    check(recovered.lsn==first+commits&&e.lsn()==recovered.lsn&&recovered.balances==vals&&recovered.tail==0,"recovery mismatch");
    for(Sz k=0;k<keys;++k){int64_t expected=initial_vals[k];for(auto& x:w)expected+=x.delta[k];check(vals[k]==U(expected),"delta mismatch");}
    check(e.retained()==keys*sizeof(Version),"GC retained history");
    check(commits+aborts==writers*ops&&reads==readers*ops,"accounting");
    double sec=double(end-start)/1e9;
    std::cout<<commits<<','<<aborts<<','<<reads<<','<<commits/sec<<','<<reads/sec<<','<<pct(wl,990)<<','<<pct(rl,990)<<','<<wl.size()<<','<<rl.size()<<','<<e.syncs()<<','<<e.max_batch()<<','<<e.rotations()<<','<<std::filesystem::file_size(dir/"data.rdb")<<','<<recovered.lsn<<','<<digest(vals)<<'\n';
}
void live(const std::filesystem::path& dir,Sz cp){
    Engine e(dir,4,4,100,cp);
    for(;;){
        U lsn;
        {auto s=e.begin();lsn=e.transfer(s,0,1,e.read(s,0)-1,e.read(s,1)+1);}
        check(lsn!=0,"single writer conflict");auto msg=std::string("ACK ")+std::to_string(lsn)+"\n";write_all(STDOUT_FILENO,reinterpret_cast<const uint8_t*>(msg.data()),msg.size());
    }
}
int main(int argc,char** argv)try{
    if(argc==3&&std::string(argv[1])=="recover"){
        auto s=load(std::filesystem::path(argv[2])/"data.rdb");
        std::cout<<s.lsn<<','<<s.base<<','<<s.tail;for(auto v:s.balances)std::cout<<','<<v;std::cout<<'\n';return 0;
    }
    if(argc==3&&std::string(argv[1])=="test"){test(argv[2]);return 0;}
    if(argc==4&&std::string(argv[1])=="live"){live(argv[2],std::stoull(argv[3]));return 0;}
    check(argc==13&&std::string(argv[1])=="bench","bench dir keys writers readers ops hold hot cap delay_us checkpoint_every seed");
    Sz k=std::stoull(argv[3]),w=std::stoull(argv[4]),r=std::stoull(argv[5]),o=std::stoull(argv[6]),h=std::stoull(argv[7]),hot=std::stoull(argv[8]),cap=std::stoull(argv[9]),delay=std::stoull(argv[10]),cp=std::stoull(argv[11]);
    check(k>=2&&k<=65536&&k%2==0&&w&&w<=64&&r<=64&&o>=16&&o<=1000000&&h&&hot<=100&&cap&&cap<=1024&&delay<=1000000&&cp<=100000000,"invalid args");
    bench(argv[2],k,w,r,o,h,hot,cap,delay,cp,std::stoull(argv[12]));
    return 0;
}catch(const std::exception& e){std::cerr<<e.what()<<'\n';return 1;}
