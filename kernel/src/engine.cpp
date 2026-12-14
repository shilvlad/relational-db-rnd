#include "rdb/engine.hpp"
#include <algorithm>
#include <atomic>
#include <array>
#include <bit>
#include <cerrno>
#include <chrono>
#include <condition_variable>
#include <cstdlib>
#include <cstring>
#include <deque>
#include <fcntl.h>
#include <future>
#include <iostream>
#include <mutex>
#include <queue>
#include <shared_mutex>
#include <stdexcept>
#include <sys/file.h>
#include <thread>
#include <unistd.h>
#include <unordered_set>
#include <vector>
namespace rdb {
namespace {
using U=std::uint64_t;
using Sz=std::size_t;
using Opt=std::optional<Blob>;
constexpr Sz max_keys=65536,max_key=128,header_size=32,max_payload=max_keys*(8+max_key+max_blob_bytes);
constexpr U image_magic=0x35424452,wal_magic=0x35584e54;
void check(bool v,const char* msg){if(!v)throw std::runtime_error(msg);}
[[noreturn]] void ioerr(const char* msg){throw std::runtime_error(std::string(msg)+": "+std::strerror(errno));}
struct FD{
    int fd;
    explicit FD(int n):fd(n){if(n<0)ioerr("open");}
    FD(const FD&)=delete;FD& operator=(const FD&)=delete;
    ~FD(){::close(fd);}
};
void write_all(int fd,const uint8_t* p,Sz n){while(n){auto k=::write(fd,p,n);if(k<0){if(errno==EINTR)continue;ioerr("write");}check(k!=0,"zero write");p+=k;n-=Sz(k);}}
Sz read_some(int fd,uint8_t* p,Sz n){Sz total=0;while(total<n){auto k=::read(fd,p+total,n-total);if(k<0){if(errno==EINTR)continue;ioerr("read");}if(!k)break;total+=Sz(k);}return total;}
void sync(int fd){while(::fsync(fd)){if(errno==EINTR)continue;ioerr("fsync");}}
void sync_dir(const std::filesystem::path& d){FD f(::open(d.c_str(),O_RDONLY|O_DIRECTORY|O_CLOEXEC));sync(f.fd);}
void fault(const char* stage){const char* s=std::getenv("RDB_FAULT");if(s&&std::string(s)==stage){auto msg=std::string("FAULT ")+stage+"\n";write_all(STDOUT_FILENO,reinterpret_cast<const uint8_t*>(msg.data()),msg.size());for(;;)::pause();}}
template<class A>void put(A& a,Sz off,U x,Sz n){for(Sz i=0;i<n;++i)a[off+i]=uint8_t(x>>(8*i));}
template<class A>U get(const A& a,Sz off,Sz n){U x=0;for(Sz i=0;i<n;++i)x|=U(a[off+i])<<(8*i);return x;}
constexpr auto crc_table(){
    std::array<uint32_t,256> a{};
    for(uint32_t i=0;i<256;++i){auto c=i;for(int j=0;j<8;++j)c=(c>>1)^(0x82f63b78U&uint32_t(0-(c&1)));a[i]=c;}
    return a;
}
constexpr auto crc_lookup=crc_table();
uint32_t crc(const uint8_t* p,Sz n){uint32_t c=~uint32_t(0);for(Sz i=0;i<n;++i)c=(c>>8)^crc_lookup[(c^p[i])&255];return ~c;}
void key_check(const std::string& k){check(!k.empty()&&k.size()<=max_key,"invalid key length");}
struct Frame{U magic,lsn;BlobWrites writes;Sz bytes;};
void append_frame(std::vector<uint8_t>& b,U magic,U lsn,const BlobWrites& w){
    check(w.size()<=max_keys&&(magic==image_magic||!w.empty()),"frame count");
    Sz payload=0;for(const auto& [k,v]:w){key_check(k);check(magic!=image_magic||v.has_value(),"image tombstone");check(!v||v->size()<=max_blob_bytes,"value too large");payload+=8+k.size()+(v?v->size():0);}
    Sz start=b.size();b.resize(start+header_size+payload+4);
    put(b,start,magic,4);put(b,start+4,5,4);put(b,start+8,lsn,8);put(b,start+16,w.size(),4);put(b,start+20,payload,4);put(b,start+28,crc(b.data()+start,28),4);
    Sz off=start+header_size;
    for(const auto& [k,v]:w){
        put(b,off,k.size(),2);put(b,off+2,v?1:0,1);put(b,off+4,v?v->size():0,4);
        std::copy(k.begin(),k.end(),b.begin()+off+8);off+=8+k.size();
        if(v){std::copy(v->begin(),v->end(),b.begin()+off);off+=v->size();}
    }
    put(b,off,crc(b.data()+start,off-start),4);
}
std::vector<uint8_t> encode(U magic,U lsn,const BlobWrites& w){std::vector<uint8_t> b;append_frame(b,magic,lsn,w);return b;}
using Clock=std::chrono::steady_clock;
U ns_since(Clock::time_point t){return std::chrono::duration_cast<std::chrono::nanoseconds>(Clock::now()-t).count();}
std::optional<Frame> decode(int fd,bool image,Sz& tail){
    std::array<uint8_t,header_size> h{};
    Sz n=read_some(fd,h.data(),h.size());
    if(n<h.size()){check(!image,"incomplete checkpoint header");tail=n;return {};}
    U magic=get(h,0,4),lsn=get(h,8,8),count=get(h,16,4),payload=get(h,20,4);
    check(magic==(image?image_magic:wal_magic)&&get(h,4,4)==5&&get(h,24,4)==0&&get(h,28,4)==crc(h.data(),28),"frame header CRC/format");
    check(count<=max_keys&&(image||count>0)&&payload<=max_payload&&payload>=9*count&&payload<=(8+max_key+max_blob_bytes)*count,"frame bounds");
    std::vector<uint8_t> b(header_size+payload+4);std::copy(h.begin(),h.end(),b.begin());
    n=read_some(fd,b.data()+header_size,payload+4);
    if(n<payload+4){check(!image,"incomplete checkpoint");tail=header_size+n;return {};}
    check(get(b,b.size()-4,4)==crc(b.data(),b.size()-4),"frame CRC");
    BlobWrites w;Sz off=header_size;std::string prev;
    for(U i=0;i<count;++i){
        check(off+8<=b.size()-4,"entry header");U len=get(b,off,2),flag=get(b,off+2,1),vlen=get(b,off+4,4);
        check(len>=1&&len<=max_key&&vlen<=max_blob_bytes&&off+8+len+vlen<=b.size()-4&&flag<=1&&get(b,off+3,1)==0&&(flag||(!image&&vlen==0)),"entry bounds");
        std::string k(reinterpret_cast<const char*>(b.data()+off+8),len);
        check(i==0||k>prev,"entry order");prev=k;off+=8+len;
        w.emplace(std::move(k),flag?Opt(std::string(reinterpret_cast<const char*>(b.data()+off),vlen)):Opt{});off+=vlen;
    }
    check(off==b.size()-4,"entry count/payload mismatch");
    return Frame{magic,lsn,std::move(w),b.size()};
}
struct Recovered{U lsn,base,bytes;Sz tail;BlobWrites values;};
Recovered recover(const std::filesystem::path& p){
    FD f(::open(p.c_str(),O_RDONLY|O_CLOEXEC));Sz tail=0;auto first=decode(f.fd,true,tail);
    check(first.has_value(),"missing checkpoint");
    Recovered r{first->lsn,first->lsn,first->bytes,0,std::move(first->writes)};
    while(auto frame=decode(f.fd,false,tail)){
        check(r.lsn!=UINT64_MAX&&frame->lsn==r.lsn+1,"non-contiguous LSN");
        for(auto& [k,v]:frame->writes){if(v)r.values[k]=v;else r.values.erase(k);}
        check(r.values.size()<=max_keys,"live key limit");
        r.lsn=frame->lsn;r.bytes+=frame->bytes;
    }
    r.tail=tail;return r;
}
struct Version{U ts;Opt value;};
// Whole-blob versions are the typed-row reference layout.
struct Cell{
    std::deque<Version> versions;
    bool gc_queued=false;
    bool live()const{return !versions.empty()&&versions.back().value.has_value();}
    U latest()const{return versions.empty()?0:versions.back().ts;}
    Opt current()const{return versions.empty()?Opt{}:versions.back().value;}
    const Blob* visible(U ts)const{auto i=std::upper_bound(versions.begin(),versions.end(),ts,[](U t,const Version& v){return t<v.ts;});if(i==versions.begin())return nullptr;const auto& v=std::prev(i)->value;return v?&*v:nullptr;}
    Opt read(U ts)const{if(auto* v=visible(ts))return *v;return {};}
    void gc(U h){while(versions.size()>1&&versions[1].ts<=h)versions.pop_front();}
};
struct Shard{mutable std::shared_mutex mutex;std::map<std::string,Cell> rows;std::deque<std::string> dirty;};
struct Request{U snapshot;const BlobWrites& writes;const std::set<std::string>& guards;const std::set<std::string>& prefix_guards;bool done=false;U lsn=0;std::condition_variable ready{};Clock::time_point queued{};};
}
struct Engine::Impl{
    std::filesystem::path dir,path,temp;
    FD lock;
    std::unique_ptr<FD> file;
    Options opts;
    mutable std::shared_mutex state;
    std::vector<std::unique_ptr<Shard>> shards;
    Sz shard_id(const std::string& k)const{
        if(!opts.split_keys.empty())return std::upper_bound(opts.split_keys.begin(),opts.split_keys.end(),k)-opts.split_keys.begin();
        return shards.size()==1?0:std::hash<std::string>{}(k)%shards.size();
    }
    Shard& shard(const std::string& k)const{return *shards[shard_id(k)];}
    std::pair<Sz,Sz> shard_span(const std::string& lower,const std::optional<std::string>& upper)const{
        if(opts.split_keys.empty())return {0,shards.size()};
        auto first=shard_id(lower);
        Sz last=upper?static_cast<Sz>(std::lower_bound(opts.split_keys.begin(),opts.split_keys.end(),*upper)-opts.split_keys.begin())+1:shards.size();
        return {first,last};
    }
    std::pair<Sz,Sz> prefix_span(const std::string& prefix)const{
        std::string upper=prefix;
        while(!upper.empty()&&static_cast<unsigned char>(upper.back())==255)upper.pop_back();
        if(upper.empty())return shard_span(prefix,std::nullopt);
        upper.back()=static_cast<char>(static_cast<unsigned char>(upper.back())+1);
        return shard_span(prefix,upper);
    }
    std::shared_mutex& read_mutex(const Shard& s)const{return shards.size()==1?state:s.mutex;}
    std::mutex registry; // used only in split snapshot mode
    std::map<U,Sz> active;
    U published=0,base=0;
    Sz live=0;
    std::atomic<U> wal_bytes{0},wal_syncs{0},checkpoint_bytes{0},checkpoints{0};
    enum Phase{batches,requests,accepted_count,queue_time,validation_time,encode_time,write_time,sync_time,install_time,ack_time,checkpoint_time,background_time,skipped,phase_count};
    std::array<std::atomic<U>,phase_count> profile{};
    void count(Phase phase,U value){if(opts.profile_commits)profile[phase].fetch_add(value,std::memory_order_relaxed);}
    Clock::time_point tick()const{return opts.profile_commits?Clock::now():Clock::time_point{};}
    void elapsed(Phase phase,Clock::time_point t){if(opts.profile_commits)count(phase,ns_since(t));}
    std::atomic<U> gc_visits{0},gc_removed{0},gc_ns{0},gc_pending{0};
    U sweep_visits=0,sweep_removed=0,sweep_pending=0; // single writer only
    std::mutex qm;
    std::condition_variable work,ack;
    std::deque<Request*> queue;
    bool stop=false;
    std::thread writer;
    struct PendingCheckpoint{U lsn=0;off_t offset=0;std::future<Sz> image;};
    PendingCheckpoint pending_checkpoint;
    U checkpoint_attempt=0;
    Impl(const std::filesystem::path& d,Options o):dir(d),path(d/"data.rdb"),temp(d/"checkpoint.tmp"),lock(::open((d/"LOCK").c_str(),O_RDWR|O_CREAT|O_CLOEXEC,0600)),opts(o){
        check(opts.batch>=1&&opts.batch<=1024&&opts.wait_us<=1000000&&opts.shards>=1&&opts.shards<=64&&opts.range_page>=1&&opts.range_page<=256,"invalid options");
        check(opts.idle_gc_ms<=60000,"idle GC interval");
        check(!opts.idle_gc_ms||opts.dirty_gc,"idle GC requires dirty GC");
        check(!opts.gc_budget||opts.dirty_gc,"GC budget requires dirty GC");
        if(!opts.split_keys.empty()){
            check(opts.split_keys.size()+1==opts.shards,"split count must equal shards minus one");
            for(Sz i=0;i<opts.split_keys.size();++i){
                key_check(opts.split_keys[i]);
                check(i==0||opts.split_keys[i-1]<opts.split_keys[i],"split keys must increase");
            }
        }
        for(Sz i=0;i<opts.shards;++i)shards.push_back(std::make_unique<Shard>());
        if(::flock(lock.fd,LOCK_EX|LOCK_NB))ioerr("database lock");
        if(std::filesystem::exists(path)){
            auto r=recover(path);published=r.lsn;base=r.base;live=r.values.size();
            file=std::make_unique<FD>(::open(path.c_str(),O_WRONLY|O_APPEND|O_CLOEXEC));
            if(r.tail&&::ftruncate(file->fd,static_cast<off_t>(r.bytes)))ioerr("truncate");
            sync(file->fd);
            for(auto& [k,v]:r.values)shard(k).rows[k].versions.push_back({published,v});
            if(::unlink(temp.c_str())&&errno!=ENOENT)ioerr("unlink temp");
            sync_dir(dir);
        }else replace(0,{},false);
        writer=std::thread([this]{loop();});
    }
    ~Impl(){
        {std::lock_guard g(qm);stop=true;}work.notify_one();writer.join();
        // Unpublished temp image is not needed for durability; the old WAL
        // already includes every ACK. Join the worker before freeing state.
        if(pending_checkpoint.image.valid()){
            pending_checkpoint.image.get();
            if(::unlink(temp.c_str())&&errno!=ENOENT)std::terminate();
        }
    }
    void replace(U ts,const BlobWrites& w,bool inject){
        if(::unlink(temp.c_str())&&errno!=ENOENT)ioerr("unlink temp");
        FD next(::open(temp.c_str(),O_WRONLY|O_CREAT|O_EXCL|O_CLOEXEC,0600));
        auto b=encode(image_magic,ts,w);write_all(next.fd,b.data(),b.size());if(inject)fault("checkpoint-written");
        sync(next.fd);if(inject)fault("checkpoint-synced");
        if(::rename(temp.c_str(),path.c_str()))ioerr("rename checkpoint");
        if(inject)fault("checkpoint-renamed");
        sync_dir(dir);if(inject)fault("checkpoint-dir-synced");
        file=std::make_unique<FD>(::open(path.c_str(),O_WRONLY|O_APPEND|O_CLOEXEC));base=ts;
        if(inject){checkpoint_bytes.fetch_add(b.size(),std::memory_order_relaxed);checkpoints.fetch_add(1,std::memory_order_relaxed);}
    }
    BlobWrites capture_checkpoint(U& ts){
        BlobWrites w;
        {
            // The coordinator is the only mutator; checkpoint capture
            // and validation run on it, never concurrently with install/GC.
            std::shared_lock l(state,std::defer_lock);if(!opts.short_writer)l.lock();
            ts=published;
            for(const auto& s:shards)for(const auto& [k,c]:s->rows)if(auto* v=c.visible(ts))w.emplace(k,*v);
        }
        return w;
    }
    void checkpoint(){
        U ts=0;auto w=capture_checkpoint(ts);replace(ts,w,true);
    }
    void start_background_checkpoint(){
        check(!pending_checkpoint.image.valid(),"checkpoint already active");
        U ts=0;auto w=capture_checkpoint(ts);
        auto offset=::lseek(file->fd,0,SEEK_END);if(offset<0)ioerr("checkpoint offset");
        if(::unlink(temp.c_str())&&errno!=ENOENT)ioerr("unlink temp");
        pending_checkpoint.lsn=ts;pending_checkpoint.offset=offset;checkpoint_attempt=ts;
        pending_checkpoint.image=std::async(std::launch::async,[this,ts,w=std::move(w)]{
            auto t=tick();
            auto b=encode(image_magic,ts,w);
            FD out(::open(temp.c_str(),O_WRONLY|O_CREAT|O_EXCL|O_CLOEXEC,0600));
            write_all(out.fd,b.data(),b.size());fault("checkpoint-written");sync(out.fd);fault("checkpoint-synced");
            // Explicit test-only bounded gate for deterministic suffix races.
            if(const char* gate=std::getenv("RDB_CHECKPOINT_TEST_GATE")){
                constexpr char marker[]="CHECKPOINT GATE\n";
                write_all(STDOUT_FILENO,reinterpret_cast<const uint8_t*>(marker),sizeof(marker)-1);
                auto deadline=Clock::now()+std::chrono::seconds(30);
                while(!std::filesystem::exists(gate)){
                    check(Clock::now()<deadline,"checkpoint test gate timeout");
                    std::this_thread::sleep_for(std::chrono::milliseconds(1));
                }
            }
            elapsed(background_time,t);return b.size();
        });
    }
    void finish_background_checkpoint(){
        auto& pending=pending_checkpoint;
        if(!pending.image.valid()||pending.image.wait_for(std::chrono::seconds(0))!=std::future_status::ready)return;
        auto t=tick();Sz image_bytes=pending.image.get();
        // Only the coordinator writes or replaces data.rdb. All frames
        // appended since capture are complete and durable at this boundary.
        auto end=::lseek(file->fd,0,SEEK_END);if(end<0)ioerr("checkpoint end");
        check(end>=pending.offset,"checkpoint suffix bounds");
        constexpr off_t max_catchup=16*1024*1024;
        if(end-pending.offset>max_catchup){
            if(::unlink(temp.c_str()))ioerr("discard checkpoint");
            checkpoint_attempt=published;count(skipped,1);elapsed(checkpoint_time,t);return;
        }
        FD in(::open(path.c_str(),O_RDONLY|O_CLOEXEC));
        FD out(::open(temp.c_str(),O_WRONLY|O_APPEND|O_CLOEXEC));
        if(::lseek(in.fd,pending.offset,SEEK_SET)<0)ioerr("checkpoint seek");
        std::array<uint8_t,65536> buffer{};
        auto remaining=end-pending.offset;
        while(remaining){
            auto n=static_cast<Sz>(std::min<off_t>(remaining,buffer.size()));
            check(read_some(in.fd,buffer.data(),n)==n,"checkpoint short suffix");
            write_all(out.fd,buffer.data(),n);remaining-=n;
        }
        fault("checkpoint-tail-written");sync(out.fd);fault("checkpoint-tail-synced");
        if(::rename(temp.c_str(),path.c_str()))ioerr("rename checkpoint");
        fault("checkpoint-renamed");sync_dir(dir);fault("checkpoint-dir-synced");
        file=std::make_unique<FD>(::open(path.c_str(),O_WRONLY|O_APPEND|O_CLOEXEC));
        base=pending.lsn;
        checkpoint_bytes.fetch_add(image_bytes+static_cast<Sz>(end-pending.offset),std::memory_order_relaxed);
        checkpoints.fetch_add(1,std::memory_order_relaxed);elapsed(checkpoint_time,t);
    }
    void maintenance(){
        if(opts.background_checkpoint){
            finish_background_checkpoint();
            if(opts.checkpoint_every&&!pending_checkpoint.image.valid()&&published-std::max(base,checkpoint_attempt)>=opts.checkpoint_every){
                auto t=tick();start_background_checkpoint();elapsed(checkpoint_time,t);
            }
        }else if(opts.checkpoint_every&&published-base>=opts.checkpoint_every){auto t=tick();checkpoint();elapsed(checkpoint_time,t);}
    }
    void install(Shard& s,const std::string& k,U ts,const Opt& v){
        auto& cell=s.rows[k];cell.versions.push_back({ts,v});
        if(opts.dirty_gc&&!cell.gc_queued&&(cell.versions.size()>1||!cell.live())){
            s.dirty.push_back(k);cell.gc_queued=true;
        }
    }
    void sweep(Shard& s,U h){
        auto& rows=s.rows;
        if(opts.dirty_gc){
            // Process only keys with historical versions or a tombstone.
            // Each key appears at most once; pinned survivors stay queued.
            Sz count=opts.gc_budget?std::min(opts.gc_budget,s.dirty.size()):s.dirty.size();
            sweep_visits+=count;
            while(count--){
                auto k=std::move(s.dirty.front());s.dirty.pop_front();
                auto i=rows.find(k);check(i!=rows.end()&&i->second.gc_queued,"dirty GC invariant");
                auto& c=i->second;auto before=c.versions.size();c.gc(h);sweep_removed+=before-c.versions.size();
                if(!c.live()&&c.latest()<=h){sweep_removed+=c.versions.size();rows.erase(i);continue;}
                if(c.versions.size()>1||!c.live())s.dirty.push_back(std::move(k));
                else c.gc_queued=false;
            }
            sweep_pending+=s.dirty.size();return;
        }
        for(auto i=rows.begin();i!=rows.end();){
            ++sweep_visits;auto before=i->second.versions.size();i->second.gc(h);sweep_removed+=before-i->second.versions.size();
            if(!i->second.live()&&i->second.latest()<=h){sweep_removed+=i->second.versions.size();i=rows.erase(i);}else {if(i->second.versions.size()>1||!i->second.live())++sweep_pending;++i;}
        }
    }
    void gc(){
        auto begin=std::chrono::steady_clock::now();sweep_visits=sweep_removed=sweep_pending=0;
        if(shards.size()==1){std::unique_lock l(state);sweep(*shards[0],horizon());}
        else{
            U h;{std::shared_lock l(state);h=horizon();}
            for(auto& s:shards){std::unique_lock l(s->mutex);sweep(*s,h);}
        }
        gc_visits.fetch_add(sweep_visits,std::memory_order_relaxed);
        gc_removed.fetch_add(sweep_removed,std::memory_order_relaxed);
        gc_pending.store(sweep_pending,std::memory_order_relaxed);
        gc_ns.fetch_add(std::chrono::duration_cast<std::chrono::nanoseconds>(std::chrono::steady_clock::now()-begin).count(),std::memory_order_relaxed);
    }
    // Caller holds state in shared/exclusive mode (exclusive in baseline
    // for mutations). Split mode always acquires registry after state.
    U horizon(){
        std::unique_lock g(registry,std::defer_lock);if(opts.split_snapshots)g.lock();
        return active.empty()?published:active.begin()->first;
    }
    U register_snapshot(){
        if(opts.split_snapshots){
            std::shared_lock l(state);std::lock_guard g(registry);
            ++active[published];return published;
        }
        std::unique_lock l(state);++active[published];return published;
    }
    void release(U ts){
        auto remove=[&](){auto i=active.find(ts);check(i!=active.end(),"snapshot release");if(!--i->second)active.erase(i);};
        if(opts.split_snapshots){std::lock_guard g(registry);remove();}
        else{std::unique_lock l(state);remove();}
    }
    U submit(U ts,const BlobWrites& w,const std::set<std::string>& guards,const std::set<std::string>& prefixes){
        Request r{ts,w,guards,prefixes};std::unique_lock l(qm);check(!stop,"closed");r.queued=tick();queue.push_back(&r);work.notify_one();if(opts.targeted_ack)r.ready.wait(l,[&]{return r.done;});else ack.wait(l,[&]{return r.done;});return r.lsn;
    }
    void loop(){
        std::vector<Request*> batch,accepted;std::vector<uint8_t> bytes;
        for(;;){
            {
             std::unique_lock l(qm);
             if(pending_checkpoint.image.valid()||opts.idle_gc_ms){
                 auto interval=pending_checkpoint.image.valid()?1:opts.idle_gc_ms;
                 work.wait_for(l,std::chrono::milliseconds(interval),[&]{return stop||!queue.empty();});
             }else work.wait(l,[&]{return stop||!queue.empty();});
             if(queue.empty()){
                 if(stop)break;
                 l.unlock();maintenance();
                 if(opts.idle_gc_ms&&gc_pending.load(std::memory_order_relaxed))gc();
                 continue;
             }
             if(opts.wait_us&&queue.size()<opts.batch&&!stop)work.wait_until(l,std::chrono::steady_clock::now()+std::chrono::microseconds(opts.wait_us),[&]{return stop||queue.size()>=opts.batch;});
             batch.clear();while(!queue.empty()&&batch.size()<opts.batch){batch.push_back(queue.front());queue.pop_front();}}
            count(batches,1);count(requests,batch.size());if(opts.profile_commits)for(auto* r:batch)elapsed(queue_time,r->queued);
            auto phase_start=tick();U encode_ns=0;
            accepted.clear();bytes.clear();U next;Sz next_live;std::unordered_set<std::string> touched;
            {
                std::shared_lock l(state,std::defer_lock);if(!opts.short_writer)l.lock();next=published;next_live=live;
                for(auto* r:batch){
                    bool conflict=false;auto proposed=static_cast<int64_t>(next_live);
                    auto changed=[&](const std::string& k){
                        auto& rows=shard(k).rows;auto i=rows.find(k);
                        return touched.contains(k)||(i!=rows.end()&&i->second.latest()>r->snapshot);
                    };
                    for(const auto& k:r->guards)if(changed(k)){conflict=true;break;}
                    if(!conflict)for(const auto& prefix:r->prefix_guards){
                        auto [first,last]=prefix_span(prefix);
                        for(Sz index=first;index<last;++index){
                            auto& rows=shards[index]->rows;
                            for(auto i=rows.lower_bound(prefix);i!=rows.end()&&i->first.starts_with(prefix);++i){if(i->second.latest()>r->snapshot){conflict=true;break;}}
                            if(conflict)break;
                        }
                        if(!conflict)for(const auto& k:touched)if(k.starts_with(prefix)){conflict=true;break;}
                        if(conflict)break;
                    }
                    if(conflict)continue;
                    for(const auto& [k,v]:r->writes){
                        auto& rows=shard(k).rows;auto i=rows.find(k);
                        if(touched.contains(k)||(i!=rows.end()&&i->second.latest()>r->snapshot)){conflict=true;break;}
                        proposed+=int(v.has_value())-int(i!=rows.end()&&i->second.live());
                    }
                    if(conflict||proposed>int64_t(max_keys))continue;
                    check(proposed>=0&&next!=UINT64_MAX,"commit bounds");
                    r->lsn=++next;next_live=Sz(proposed);accepted.push_back(r);
                    for(const auto& [k,v]:r->writes){(void)v;touched.insert(k);}
                    auto t=tick();append_frame(bytes,wal_magic,r->lsn,r->writes);if(opts.profile_commits)encode_ns+=ns_since(t);
                }
            }
            if(opts.profile_commits){count(encode_time,encode_ns);count(validation_time,ns_since(phase_start)-encode_ns);}
            count(accepted_count,accepted.size());
            if(!accepted.empty()){
                phase_start=tick();fault("before-wal");
                if(const char* s=std::getenv("RDB_FAULT");s&&std::string(s)=="partial-wal"){write_all(file->fd,bytes.data(),17);fault("partial-wal");}
                write_all(file->fd,bytes.data(),bytes.size());elapsed(write_time,phase_start);fault("wal-written");phase_start=tick();sync(file->fd);elapsed(sync_time,phase_start);wal_bytes.fetch_add(bytes.size(),std::memory_order_relaxed);wal_syncs.fetch_add(1,std::memory_order_relaxed);fault("wal-synced");phase_start=tick();
                {
                    std::unique_lock l(state,std::defer_lock);
                    const bool split=opts.short_publish&&shards.size()>1;
                    if(!split)l.lock();
                    // Versions have future LSNs and cannot be observed by
                    // any registered snapshot until the publication below.
                    bool first_install=true;
                    for(auto* r:accepted)for(const auto& [k,v]:r->writes){
                        {
                            auto& s=shard(k);std::unique_lock guard(s.mutex,std::defer_lock);
                            if(shards.size()>1)guard.lock();
                            install(s,k,r->lsn,v);
                        }
                        // Deterministic crash after installing just one key,
                        // while the durable batch LSN remains unpublished.
                        if(first_install){first_install=false;fault("install-partial");}
                    }
                    if(split)l.lock();
                    published=next;live=next_live;
                }
                elapsed(install_time,phase_start);fault("published");
            }
            phase_start=tick();
            {
                std::lock_guard l(qm);
                for(auto* r:batch){
                    r->done=true;
                    // Notify before releasing qm; the request lives on
                    // the submitting thread's stack and may die afterwards.
                    if(opts.targeted_ack)r->ready.notify_one();
                }
            }
            if(!opts.targeted_ack)ack.notify_all();
            elapsed(ack_time,phase_start);
            maintenance();
            if(!opts.dirty_gc||!accepted.empty()||gc_pending.load(std::memory_order_relaxed))gc();
        }
    }
};
Engine::Engine(const std::filesystem::path& d,Options o):p(std::make_shared<Impl>(d,o)){}
Engine::~Engine()=default;
Diagnostics Engine::diagnostics()const{return {p->gc_visits.load(),p->gc_removed.load(),p->gc_ns.load(),p->gc_pending.load()};}
CommitProfile Engine::commit_profile()const{
    const auto& a=p->profile;return {a[0].load(),a[1].load(),a[2].load(),a[3].load(),a[4].load(),a[5].load(),a[6].load(),a[7].load(),a[8].load(),a[9].load(),a[10].load(),a[11].load(),a[12].load()};
}
Metrics Engine::metrics()const{return {p->wal_bytes.load(),p->wal_syncs.load(),p->checkpoint_bytes.load(),p->checkpoints.load()};}
Engine::Transaction::Transaction(std::shared_ptr<Impl> owner,Lsn ts):p(std::move(owner)),timestamp(ts){}
Engine::Transaction::~Transaction(){if(open)close();}
void Engine::Transaction::ensure()const{check(open,"transaction closed");}
void Engine::Transaction::close(){open=false;writes.clear();p->release(timestamp);}
Engine::Transaction Engine::begin(){return Transaction(p,p->register_snapshot());}
Lsn Engine::lsn()const{std::shared_lock l(p->state);return p->published;}
Sz Engine::live_keys()const{std::shared_lock l(p->state);return p->live;}
Opt Engine::Transaction::read_blob(const std::string& k)const{
    ensure();key_check(k);auto w=writes.find(k);if(w!=writes.end())return w->second;
    auto& s=p->shard(k);std::shared_lock l(p->read_mutex(s));auto i=s.rows.find(k);return i==s.rows.end()?Opt{}:i->second.read(timestamp);
}
void Engine::Transaction::visit_prefix(const std::string& prefix,const std::function<void(const std::string&,const Blob&)>& visitor)const{
    ensure();auto [first,last]=p->prefix_span(prefix);
    for(Sz index=first;index<last;++index){
        auto& s=*p->shards[index];std::shared_lock l(p->read_mutex(s));
        for(auto i=s.rows.lower_bound(prefix);i!=s.rows.end()&&i->first.starts_with(prefix);++i){
            if(writes.contains(i->first))continue;
            if(auto* v=i->second.visible(timestamp))visitor(i->first,*v);
        }
    }
    for(auto i=writes.lower_bound(prefix);i!=writes.end()&&i->first.starts_with(prefix);++i)if(i->second)visitor(i->first,*i->second);
}
BlobWrites Engine::Transaction::scan_blob(const std::string& prefix)const{
    ensure();BlobWrites out;
    auto [first,last]=p->prefix_span(prefix);
    for(Sz index=first;index<last;++index){auto& s=p->shards[index];std::shared_lock l(p->read_mutex(*s));for(auto i=s->rows.lower_bound(prefix);i!=s->rows.end()&&i->first.starts_with(prefix);++i)if(auto v=i->second.read(timestamp))out.emplace(i->first,v);}
    for(auto i=writes.lower_bound(prefix);i!=writes.end()&&i->first.starts_with(prefix);++i){if(i->second)out[i->first]=i->second;else out.erase(i->first);}
    return out;
}
std::vector<std::pair<std::string,Blob>> Engine::Transaction::range_blob(const std::string& lower,const std::string& upper,bool reverse,Sz limit)const{
    ensure();std::vector<std::pair<std::string,Blob>> out;
    if(lower>=upper||!limit)return out;
    auto [shard_first,shard_last]=p->shard_span(lower,upper);
    if(p->shards.size()>1&&p->opts.range_merge==RangeMerge::concat&&!p->opts.split_keys.empty()){
        // Range partitions already define a total order. Merge one shard
        // and its private overlay at a time; stop before touching later shards.
        auto visit=[&](Sz index){
            const auto& splits=p->opts.split_keys;
            const auto& lo=index?std::max(lower,splits[index-1]):lower;
            const auto& hi=index<splits.size()?std::min(upper,splits[index]):upper;
            auto& s=*p->shards[index];std::shared_lock latch(s.mutex);
            auto a=s.rows.lower_bound(lo),ae=s.rows.lower_bound(hi);
            auto b=writes.lower_bound(lo),be=writes.lower_bound(hi);
            auto merge=[&](auto i,auto end,auto j,auto last,auto less){
                while(out.size()<limit&&(i!=end||j!=last)){
                    if(j==last||(i!=end&&less(i->first,j->first))){
                        if(auto* v=i->second.visible(timestamp))out.emplace_back(i->first,*v);
                        ++i;
                    }else{
                        if(i!=end&&i->first==j->first)++i;
                        if(j->second)out.emplace_back(j->first,*j->second);
                        ++j;
                    }
                }
            };
            if(reverse)merge(std::make_reverse_iterator(ae),std::make_reverse_iterator(a),std::make_reverse_iterator(be),std::make_reverse_iterator(b),std::greater<std::string>{});
            else merge(a,ae,b,be,std::less<std::string>{});
        };
        if(reverse){for(Sz i=shard_last;i>shard_first&&out.size()<limit;--i)visit(i-1);}
        else{for(Sz i=shard_first;i<shard_last&&out.size()<limit;++i)visit(i);}
        return out;
    }
    if(p->shards.size()>1&&p->opts.range_merge==RangeMerge::paged){
        // A pinned transaction snapshot makes repeated seeks safe, even
        // across writer publication and GC. No iterators escape the latch.
        using Entry=std::pair<std::string,Blob>;
        struct Cursor{std::vector<Entry> page;Sz pos=0;std::optional<std::string> last;bool exhausted=false;};
        std::vector<Cursor> cursors(p->shards.size());
        auto refill=[&](Sz id){
            auto& c=cursors[id];c.page.clear();c.pos=0;
            if(c.exhausted)return;
            auto& shard=*p->shards[id];
            std::shared_lock latch(shard.mutex);
            const auto& rows=shard.rows;
            Sz count=std::min(p->opts.range_page,limit-out.size());
            auto collect=[&](auto i,auto end){
                for(;i!=end&&c.page.size()<count;++i){
                    if(writes.contains(i->first))continue;
                    if(auto* v=i->second.visible(timestamp))c.page.emplace_back(i->first,*v);
                }
                c.exhausted=i==end;
            };
            if(reverse){
                auto first=c.last?rows.lower_bound(*c.last):rows.lower_bound(upper);
                collect(std::make_reverse_iterator(first),std::make_reverse_iterator(rows.lower_bound(lower)));
            }else{
                auto first=c.last?rows.upper_bound(*c.last):rows.lower_bound(lower);
                collect(first,rows.lower_bound(upper));
            }
            if(!c.page.empty())c.last=c.page.back().first;
        };
        auto less=[&](const std::string& a,const std::string& b){return reverse?a>b:a<b;};
        auto cmp=[&](Sz a,Sz b){return less(cursors[b].page[cursors[b].pos].first,cursors[a].page[cursors[a].pos].first);};
        std::priority_queue<Sz,std::vector<Sz>,decltype(cmp)> heap(cmp);
        for(Sz i=shard_first;i<shard_last;++i){refill(i);if(!cursors[i].page.empty())heap.push(i);}
        auto merge=[&](auto w,auto end){
            auto skip=[&](){while(w!=end&&!w->second)++w;};skip();
            while(out.size()<limit&&(!heap.empty()||w!=end)){
                if(w!=end&&(heap.empty()||less(w->first,cursors[heap.top()].page[cursors[heap.top()].pos].first))){
                    out.emplace_back(w->first,*w->second);++w;skip();
                }else{
                    auto i=heap.top();heap.pop();auto& c=cursors[i];
                    out.push_back(std::move(c.page[c.pos++]));
                    if(out.size()==limit)break;
                    if(c.pos==c.page.size())refill(i);
                    if(c.pos<c.page.size())heap.push(i);
                }
            }
        };
        auto b=writes.lower_bound(lower),e=writes.lower_bound(upper);
        if(reverse)merge(std::make_reverse_iterator(e),std::make_reverse_iterator(b));else merge(b,e);
        return out;
    }
    if(p->shards.size()>1&&(p->opts.range_merge==RangeMerge::heap||p->opts.range_merge==RangeMerge::concat)){
        // Keep iterators and version references valid for this statement.
        // Lock shards in ascending order, never acquire state here.
        // The single writer holds at most one shard latch at a time.
        std::vector<std::shared_lock<std::shared_mutex>> held;
        held.reserve(shard_last-shard_first);
        for(Sz i=shard_first;i<shard_last;++i)held.emplace_back(p->shards[i]->mutex);
        auto merge=[&](auto begin,auto end,auto private_begin,auto private_end,auto less){
            using Iterator=decltype(begin(*p->shards[0]));
            struct Cursor{Iterator it,last;const Blob* value=nullptr;};
            std::vector<Cursor> cursors;cursors.reserve(shard_last-shard_first);
            auto advance=[&](Cursor& c){
                c.value=nullptr;
                for(;c.it!=c.last;++c.it){
                    if(!writes.empty()&&writes.contains(c.it->first))continue;
                    if(auto* v=c.it->second.visible(timestamp)){c.value=v;return;}
                }
            };
            auto cmp=[&](Sz a,Sz b){return less(cursors[b].it->first,cursors[a].it->first);};
            std::priority_queue<Sz,std::vector<Sz>,decltype(cmp)> heap(cmp);
            for(Sz i=shard_first;i<shard_last;++i){
                auto& shard=p->shards[i];
                cursors.push_back({begin(*shard),end(*shard)});
                advance(cursors.back());
                if(cursors.back().value)heap.push(cursors.size()-1);
            }
            auto w=private_begin;
            auto skip_deleted=[&](){while(w!=private_end&&!w->second)++w;};
            skip_deleted();
            while(out.size()<limit&&(!heap.empty()||w!=private_end)){
                if(w!=private_end&&(heap.empty()||less(w->first,cursors[heap.top()].it->first))){
                    out.emplace_back(w->first,*w->second);++w;skip_deleted();
                }else{
                    auto i=heap.top();heap.pop();auto& c=cursors[i];
                    out.emplace_back(c.it->first,*c.value);
                    if(out.size()==limit)break;
                    ++c.it;advance(c);if(c.value)heap.push(i);
                }
            }
        };
        auto b=writes.lower_bound(lower),e=writes.lower_bound(upper);
        if(reverse)merge([&](const Shard& s){return std::make_reverse_iterator(s.rows.lower_bound(upper));},
                         [&](const Shard& s){return std::make_reverse_iterator(s.rows.lower_bound(lower));},
                         std::make_reverse_iterator(e),std::make_reverse_iterator(b),std::greater<std::string>{});
        else merge([&](const Shard& s){return s.rows.lower_bound(lower);},
                   [&](const Shard& s){return s.rows.lower_bound(upper);},
                   b,e,std::less<std::string>{});
        return out;
    }
    if(p->shards.size()>1){
        // Each shard contributes at most limit visible non-overridden rows.
        // Merge into a bounded ordered result; local writes shadow all shards.
        std::map<std::string,Blob> best;
        auto add=[&](const std::string& k,Blob v){
            best.emplace(k,std::move(v));
            if(best.size()>limit)best.erase(reverse?best.begin():std::prev(best.end()));
        };
        for(auto i=writes.lower_bound(lower);i!=writes.end()&&i->first<upper;++i)if(i->second)add(i->first,*i->second);
        for(Sz index=shard_first;index<shard_last;++index){
            auto& s=p->shards[index];
            std::shared_lock l(s->mutex);
            auto first=s->rows.lower_bound(lower),last=s->rows.lower_bound(upper);
            auto collect=[&](auto i,auto end){
                Sz count=0;for(;i!=end&&count<limit;++i){
                    if(writes.contains(i->first))continue;
                    if(auto v=i->second.read(timestamp)){add(i->first,std::move(*v));++count;}
                }
            };
            if(reverse)collect(std::make_reverse_iterator(last),std::make_reverse_iterator(first));else collect(first,last);
        }
        out.reserve(best.size());
        if(reverse)for(auto i=best.rbegin();i!=best.rend();++i)out.emplace_back(i->first,std::move(i->second));
        else for(auto& [k,v]:best)out.emplace_back(k,std::move(v));
        return out;
    }
    std::shared_lock l(p->state);
    auto& rows=p->shards[0]->rows;
    auto a=rows.lower_bound(lower),ae=rows.lower_bound(upper);
    auto b=writes.lower_bound(lower),be=writes.lower_bound(upper);
    auto collect=[&](auto i,auto end,auto j,auto last,auto less){
        while(out.size()<limit&&(i!=end||j!=last)){
            if(j==last||(i!=end&&less(i->first,j->first))){
                if(auto v=i->second.read(timestamp))out.emplace_back(i->first,std::move(*v));
                ++i;
            }else{
                if(i!=end&&i->first==j->first)++i;
                if(j->second)out.emplace_back(j->first,*j->second);
                ++j;
            }
        }
    };
    if(reverse)collect(std::make_reverse_iterator(ae),std::make_reverse_iterator(a),std::make_reverse_iterator(be),std::make_reverse_iterator(b),std::greater<std::string>{});
    else collect(a,ae,b,be,std::less<std::string>{});
    return out;
}
void Engine::Transaction::write_blob(const std::string& k,Blob v){check(v.size()<=max_blob_bytes,"value too large");ensure();key_check(k);check(writes.contains(k)||writes.size()<max_keys,"write set limit");writes[k]=std::move(v);}
namespace {
Blob scalar_encode(Value v){Blob b(8,'\0');U bits=std::bit_cast<U>(v);for(Sz i=0;i<8;++i)b[i]=static_cast<char>(bits>>(8*i));return b;}
Value scalar_decode(const Blob& b){check(b.size()==8,"not a scalar value");U bits=0;for(Sz i=0;i<8;++i)bits|=U(static_cast<unsigned char>(b[i]))<<(8*i);return std::bit_cast<Value>(bits);}
}
std::optional<Value> Engine::Transaction::read(const std::string& k)const{auto b=read_blob(k);return b?std::optional<Value>(scalar_decode(*b)):std::nullopt;}
Writes Engine::Transaction::scan(const std::string& prefix)const{Writes out;for(const auto& [k,v]:scan_blob(prefix))out.emplace(k,scalar_decode(*v));return out;}
void Engine::Transaction::write(const std::string& k,Value v){write_blob(k,scalar_encode(v));}
void Engine::Transaction::watch_key(const std::string& k){ensure();key_check(k);guards.insert(k);}
void Engine::Transaction::watch_prefix(const std::string& k){ensure();key_check(k);prefix_guards.insert(k);}
void Engine::Transaction::apply_blob(BlobWrites changes){
    ensure();Sz count=writes.size();
    for(const auto& [k,v]:changes){key_check(k);check(!v||v->size()<=max_blob_bytes,"value too large");count+=!writes.contains(k);}
    check(count<=max_keys,"write set limit");
    // All validation before changing the private write set. Merge moves nodes.
    writes.merge(changes);
    for(auto& [k,v]:changes)writes.at(k)=std::move(v);
}
void Engine::Transaction::erase(const std::string& k){ensure();key_check(k);check(writes.contains(k)||writes.size()<max_keys,"write set limit");writes[k]=std::nullopt;}
Commit Engine::Transaction::commit(){ensure();if(writes.empty()){close();return {true,0};}U ts=p->submit(timestamp,writes,guards,prefix_guards);close();return {ts!=0,ts};}
void Engine::Transaction::rollback(){ensure();close();}
}
