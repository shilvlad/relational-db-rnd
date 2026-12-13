// EXP-004 v3: arbitrary key write sets, transactional API and variable-length WAL.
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

constexpr uint32_t db_magic=0x33424452,tx_magic=0x33584e54;
constexpr Sz frame_header=24;
using Writes=std::map<Sz,U>;
void sync_dir(const std::filesystem::path& path){FD d(::open(path.c_str(),O_RDONLY|O_DIRECTORY|O_CLOEXEC));sync_fd(d.fd);}
void fault(const char* stage){
    const char* s=std::getenv("RDB_FAULT");
    if(s&&std::string(s)==stage){auto msg=std::string("FAULT ")+stage+"\n";write_all(STDOUT_FILENO,reinterpret_cast<const uint8_t*>(msg.data()),msg.size());for(;;)::pause();}
}
struct State{U lsn=0,base=0;std::vector<U> balances;Sz tail=0;U valid_bytes=0;};
std::vector<uint8_t> image(U lsn,const std::vector<U>& vals){
    std::vector<uint8_t> b(32+8*vals.size()+4);
    put(b,0,db_magic,4);put(b,4,3,4);put(b,8,vals.size(),8);put(b,16,lsn,8);put(b,24,initial,8);
    for(Sz k=0;k<vals.size();++k)put(b,32+8*k,vals[k],8);
    put(b,b.size()-4,crc32c(b.data(),b.size()-4),4);return b;
}
std::vector<uint8_t> tx_record(U lsn,const Writes& writes){
    check(!writes.empty()&&writes.size()<=65536,"invalid write count");
    std::vector<uint8_t> r(frame_header+16*writes.size()+4);
    put(r,0,tx_magic,4);put(r,4,3,4);put(r,8,lsn,8);put(r,16,writes.size(),4);
    put(r,20,crc32c(r.data(),20),4);
    Sz off=frame_header;
    for(auto [k,v]:writes){put(r,off,k,8);put(r,off+8,v,8);off+=16;}
    put(r,off,crc32c(r.data(),off),4);return r;
}
State load(const std::filesystem::path& path){
    FD f(::open(path.c_str(),O_RDONLY|O_CLOEXEC));
    Header h{};check(read_some(f.fd,h.data(),h.size())==h.size(),"incomplete image header");
    U keys=get(h,8,8);check(get(h,0,4)==db_magic&&get(h,4,4)==3&&keys>=1&&keys<=65536&&get(h,24,8)==initial,"invalid image header");
    std::vector<uint8_t> bytes(32+keys*8+4);std::copy(h.begin(),h.end(),bytes.begin());
    check(read_some(f.fd,bytes.data()+32,bytes.size()-32)==bytes.size()-32,"incomplete checkpoint");
    check(get(bytes,bytes.size()-4,4)==crc32c(bytes.data(),bytes.size()-4),"checkpoint CRC");
    State s;s.lsn=s.base=get(h,16,8);s.balances.resize(keys);
    for(Sz k=0;k<keys;++k)s.balances[k]=get(bytes,32+8*k,8);
    s.valid_bytes=bytes.size();
    while(true){
        std::array<uint8_t,frame_header> h2{};
        Sz n=read_some(f.fd,h2.data(),h2.size());
        if(n<h2.size()){s.tail=n;break;}
        check(get(h2,0,4)==tx_magic&&get(h2,4,4)==3&&get(h2,20,4)==crc32c(h2.data(),20),"WAL header CRC/format");
        check(s.lsn!=UINT64_MAX&&get(h2,8,8)==s.lsn+1,"WAL LSN");
        U count=get(h2,16,4);check(count>=1&&count<=keys,"WAL write count");
        std::vector<uint8_t> rec(frame_header+16*count+4);std::copy(h2.begin(),h2.end(),rec.begin());
        n=read_some(f.fd,rec.data()+frame_header,rec.size()-frame_header);
        if(n<rec.size()-frame_header){s.tail=frame_header+n;break;}
        check(get(rec,rec.size()-4,4)==crc32c(rec.data(),rec.size()-4),"WAL record CRC");
        Writes writes;
        U prev=0;
        for(Sz i=0;i<count;++i){
            Sz off=frame_header+16*i;U k=get(rec,off,8),v=get(rec,off+8,8);
            check(k<keys&&(i==0||k>prev),"WAL key order/range");prev=k;writes.emplace(k,v);
        }
        for(auto [k,v]:writes)s.balances[k]=v;
        ++s.lsn;s.valid_bytes+=rec.size();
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
struct Request{U snapshot;const Writes& writes;bool done=false;U lsn=0;};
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
                    bool conflict=false;
                    for(auto [k,v]:r->writes){(void)v;if(rows[k].current.ts>r->snapshot||touched.contains(k)){conflict=true;break;}}
                    if(conflict)continue;
                    check(next!=UINT64_MAX,"LSN exhausted");
                    r->lsn=++next;
                    for(auto [k,v]:r->writes){(void)v;touched.insert(k);}
                    accepted.push_back(r);
                    auto rec=tx_record(r->lsn,r->writes);bytes.insert(bytes.end(),rec.begin(),rec.end());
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
                    for(auto* r:accepted)for(auto [k,v]:r->writes)rows[k].install(r->lsn,v);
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
    struct Commit{bool ok;U lsn;};
    class Transaction{
        friend class Engine;
        Engine* owner;U timestamp;bool open=true;
        Writes writes;
        Transaction(Engine* e,U t):owner(e),timestamp(t){}
        void ensure()const{check(open,"transaction closed");}
        void close(){open=false;writes.clear();owner->release(timestamp);}
    public:
        Transaction(const Transaction&)=delete;Transaction& operator=(const Transaction&)=delete;
        Transaction(Transaction&&)=delete;Transaction& operator=(Transaction&&)=delete;
        ~Transaction(){if(open)close();}
        U ts()const{return timestamp;}
        U read(Sz k)const{
            ensure();check(k<owner->rows.size(),"key out of range");
            auto i=writes.find(k);if(i!=writes.end())return i->second;
            std::shared_lock l(owner->state);return owner->rows[k].read(timestamp);
        }
        void write(Sz k,U v){ensure();check(k<owner->rows.size(),"key out of range");writes[k]=v;}
        void rollback(){ensure();close();}
        Commit commit(){
            ensure();
            if(writes.empty()){close();return {true,0};}
            U lsn=owner->submit(timestamp,writes);close();return {lsn!=0,lsn};
        }
    };
    Engine(const std::filesystem::path& d,Sz keys,Sz batch,Sz delay,Sz cp):
        dir(d),path(d/"data.rdb"),temp(d/"checkpoint.tmp"),
        lockfile(::open((d/"LOCK").c_str(),O_RDWR|O_CREAT|O_CLOEXEC,0600)),batch_limit(batch),wait_us(delay),checkpoint_every(cp){
        check(keys>=1&&keys<=65536&&batch>=1&&batch<=1024&&delay<=1000000,"invalid engine configuration");
        if(::flock(lockfile.fd,LOCK_EX|LOCK_NB))io_error("database lock");
        if(std::filesystem::exists(path)){
            auto s=load(path);check(s.balances.size()==keys,"key count mismatch");
            published=s.lsn;base=s.base;
            file=std::make_unique<FD>(::open(path.c_str(),O_WRONLY|O_APPEND|O_CLOEXEC));
            if(s.tail){
                U length=s.valid_bytes;
                if(::ftruncate(file->fd,static_cast<off_t>(length)))io_error("truncate tail");
            }
            // A complete unacknowledged suffix can survive process death in cache.
            // Sync recovered state before allowing any new snapshot to observe it.
            sync_fd(file->fd);
            for(Sz k=0;k<keys;++k)rows.emplace_back(k,s.balances[k],published);
            if(::unlink(temp.c_str())&&errno!=ENOENT)io_error("remove stale checkpoint");
            sync_dir(dir);
        }else{
            std::vector<U> vals(keys,initial);replace_image(0,vals,false);
            for(Sz k=0;k<keys;++k)rows.emplace_back(k,initial,0);
        }
        writer=std::thread([this]{loop();});
    }
    Transaction begin(){std::unique_lock l(state);++active[published];return Transaction(this,published);}
private:
    U submit(U snapshot,const Writes& writes){
        Request r{snapshot,writes};
        std::unique_lock l(queue_mutex);check(!stop,"closed");queue.push_back(&r);work.notify_one();
        ack.wait(l,[&]{return r.done;});return r.lsn;
    }
public:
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
        Engine e(dir,8,8,100,16);
        auto pinned=e.begin();
        {
            auto t=e.begin();t.write(0,7);t.write(0,9);t.write(7,11);
            check(t.read(0)==9&&t.read(7)==11&&pinned.read(0)==initial,"read own writes / isolation");
            t.rollback();check(e.lsn()==0,"rollback advanced LSN");
            bool rejected=false;try{(void)t.read(0);}catch(const std::runtime_error&){rejected=true;}check(rejected,"closed transaction accepted read");
        }
        {auto t=e.begin();t.write(2,8);} // implicit rollback
        {auto t=e.begin();check(t.read(2)==initial,"implicit rollback");auto c=t.commit();check(c.ok&&c.lsn==0,"read-only commit");}
        auto stale=e.begin();
        for(U i=1;i<=128;++i){
            auto t=e.begin();for(Sz k:{0,2,4,7})t.write(k,initial+i);
            auto c=t.commit();check(c.ok&&c.lsn==i,"multi-key commit");
            check(pinned.read(0)==initial&&pinned.read(7)==initial,"pinned across checkpoint");
        }
        stale.write(1,42);stale.write(7,42);check(!stale.commit().ok,"overlap conflict");
        {auto t=e.begin();check(t.read(1)==initial&&t.read(7)==initial+128,"atomic abort");}
        // SI allows write skew for disjoint write sets; deliberately retain this behavior.
        {auto a=e.begin();auto b=e.begin();check(a.read(1)==initial&&b.read(3)==initial,"skew read");a.write(3,0);b.write(1,0);check(a.commit().ok&&b.commit().ok,"SI disjoint writes");}
        pinned.rollback();
        // One writer, exact timestamp oracle with overlapping readers.
        std::atomic<bool> done=false;
        std::barrier gate(2);
        std::thread w([&]{gate.arrive_and_wait();for(U i=1;i<=128;++i){auto t=e.begin();for(Sz k:{0,2,4,7})t.write(k,initial+128+i);check(t.commit().ok,"oracle commit");}done.store(true);});
        gate.arrive_and_wait();
        do{auto t=e.begin();U expected=initial+128+t.ts()-130;for(Sz k:{0,2,4,7})check(t.read(k)==expected,"exact concurrent multi-key snapshot");}while(!done.load());
        w.join();e.finish();check(e.retained()==8*sizeof(Version)&&e.rotations()>0,"GC/checkpoint");
    }
    {
        Engine e(dir,8,1,0,16);check(e.lsn()==258,"reopen LSN");
        auto t=e.begin();check(t.read(0)==initial+256&&t.read(1)==0,"reopen value");
        for(Sz k=0;k<8;++k){t.write(k,k);}check(t.commit().lsn==259,"whole table commit");e.finish();
    }
    auto r=load(dir/"data.rdb");check(r.lsn==259,"final replay");for(Sz k=0;k<8;++k)check(r.balances[k]==k,"whole table replay");
    std::cout<<"PASS transactional API, rollback, read-own-writes, overlap abort, SI write skew, exact concurrent snapshots, restart\n";
}
struct Result{U commits=0,aborts=0,reads=0,rollbacks=0;std::vector<U> delta,lat;};
void bench(const std::filesystem::path& dir,Sz keys,Sz writers,Sz readers,Sz ops,Sz width,Sz hot,Sz cap,Sz delay,Sz cp,U seed){
    Engine e(dir,keys,cap,delay,cp);auto initial_vals=e.values();U first=e.lsn();
    std::vector<Result> w(writers),r(readers);for(auto& x:w)x.delta.resize(keys);
    U start=0;std::barrier gate(static_cast<std::ptrdiff_t>(writers+readers+1),[&]() noexcept{start=ns();});
    std::vector<std::thread> threads;
    for(Sz t=0;t<writers;++t)threads.emplace_back([&,t]{
        std::mt19937_64 rng(seed+t);auto& out=w[t];gate.arrive_and_wait();
        for(Sz i=0;i<ops;++i){
            std::vector<Sz> selected;
            if(rng()%100<hot)selected.push_back(0);
            while(selected.size()<width){Sz k=rng()%keys;if(std::find(selected.begin(),selected.end(),k)==selected.end())selected.push_back(k);}
            U start_tx=ns();auto tx=e.begin();
            for(auto k:selected){U val=tx.read(k);tx.write(k,val+1);check(tx.read(k)==val+1,"own write");}
            if(i%16==0){tx.rollback();++out.rollbacks;continue;}
            auto c=tx.commit();
            if(c.ok){++out.commits;for(auto k:selected)++out.delta[k];if(i%8==1)out.lat.push_back(ns()-start_tx);}else ++out.aborts;
        }
    });
    for(Sz t=0;t<readers;++t)threads.emplace_back([&,t]{
        std::mt19937_64 rng(seed+100000+t);auto& out=r[t];gate.arrive_and_wait();
        for(Sz i=0;i<ops;++i){
            auto tx=e.begin();std::vector<std::pair<Sz,U>> observed;
            for(Sz j=0;j<width;++j){Sz k=rng()%keys;observed.emplace_back(k,tx.read(k));}
            std::this_thread::yield();
            for(auto [k,v]:observed)check(tx.read(k)==v,"repeatable snapshot");
            check(tx.commit().ok,"read-only commit");++out.reads;
        }
    });
    gate.arrive_and_wait();for(auto& t:threads)t.join();e.finish();U end=ns();
    U commits=0,aborts=0,reads=0,rollbacks=0;std::vector<U> lat;
    for(auto& x:w){commits+=x.commits;aborts+=x.aborts;rollbacks+=x.rollbacks;lat.insert(lat.end(),x.lat.begin(),x.lat.end());}
    for(auto& x:r)reads+=x.reads;
    auto recovered=load(dir/"data.rdb");auto vals=e.values();
    check(recovered.lsn==first+commits&&e.lsn()==recovered.lsn&&recovered.balances==vals&&recovered.tail==0,"recovery mismatch");
    for(Sz k=0;k<keys;++k){U expected=initial_vals[k];for(auto& x:w)expected+=x.delta[k];check(vals[k]==expected,"delta mismatch");}
    check(e.retained()==keys*sizeof(Version),"GC retained history");
    check(commits+aborts+rollbacks==writers*ops&&reads==readers*ops,"accounting");
    double sec=double(end-start)/1e9;
    std::cout<<commits<<','<<aborts<<','<<rollbacks<<','<<reads<<','<<commits/sec<<','<<pct(lat,990)<<','<<lat.size()<<','<<e.syncs()<<','<<e.max_batch()<<','<<e.rotations()<<','<<std::filesystem::file_size(dir/"data.rdb")<<','<<recovered.lsn<<','<<digest(vals)<<'\n';
}
void live(const std::filesystem::path& dir,Sz cp){
    Engine e(dir,8,4,100,cp);
    for(;;){
        auto t=e.begin();for(Sz k:{0,2,4,7})t.write(k,t.read(k)+1);
        auto c=t.commit();check(c.ok,"single writer conflict");
        auto msg=std::string("ACK ")+std::to_string(c.lsn)+"\n";write_all(STDOUT_FILENO,reinterpret_cast<const uint8_t*>(msg.data()),msg.size());
    }
}
int main(int argc,char** argv)try{
    if(argc==3&&std::string(argv[1])=="recover"){
        auto s=load(std::filesystem::path(argv[2])/"data.rdb");
        std::cout<<s.lsn<<','<<s.base<<','<<s.tail;for(auto v:s.balances)std::cout<<','<<v;std::cout<<'\n';return 0;
    }
    if(argc==3&&std::string(argv[1])=="test"){test(argv[2]);return 0;}
    if(argc==4&&std::string(argv[1])=="live"){live(argv[2],std::stoull(argv[3]));return 0;}
    check(argc==13&&std::string(argv[1])=="bench","bench dir keys writers readers ops width hot cap delay_us checkpoint_every seed");
    Sz k=std::stoull(argv[3]),w=std::stoull(argv[4]),r=std::stoull(argv[5]),o=std::stoull(argv[6]),width=std::stoull(argv[7]),hot=std::stoull(argv[8]),cap=std::stoull(argv[9]),delay=std::stoull(argv[10]),cp=std::stoull(argv[11]);
    check(k>=1&&k<=65536&&w&&w<=64&&r<=64&&o>=16&&o<=1000000&&width>=1&&width<=k&&width<=64&&hot<=100&&cap&&cap<=1024&&delay<=1000000,"invalid args");
    bench(argv[2],k,w,r,o,width,hot,cap,delay,cp,std::stoull(argv[12]));
    return 0;
}catch(const std::exception& e){std::cerr<<e.what()<<'\n';return 1;}
