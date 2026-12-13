// EXP-004: standalone durable transaction-log microbenchmark (Linux).
#include <algorithm>
#include <array>
#include <atomic>
#include <barrier>
#include <cerrno>
#include <chrono>
#include <condition_variable>
#include <cstdint>
#include <cstring>
#include <deque>
#include <filesystem>
#include <iostream>
#include <mutex>
#include <random>
#include <stdexcept>
#include <string>
#include <thread>
#include <unordered_set>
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
void init_file(int fd,const std::filesystem::path& path,Sz keys){
    auto h=header(keys);write_all(fd,h.data(),h.size());sync_fd(fd);
    auto parent=path.parent_path();if(parent.empty())parent=".";
    FD dir(::open(parent.c_str(),O_RDONLY|O_DIRECTORY|O_CLOEXEC));sync_fd(dir.fd);
}
struct Replay{U count=0,tail=0;std::vector<U> balances;};
Replay recover(const std::filesystem::path& path){
    FD f(::open(path.c_str(),O_RDONLY|O_CLOEXEC));
    Header h{};check(read_some(f.fd,h.data(),h.size())==h.size(),"incomplete WAL header");
    check(get(h,0,4)==header_magic&&get(h,4,4)==1&&get(h,16,8)==initial&&get(h,24,4)==0&&get(h,28,4)==crc32c(h.data(),28),"invalid WAL header");
    U keys=get(h,8,8);check(keys>=2&&keys<=65536,"invalid key count");
    Replay out;out.balances.assign(keys,initial);std::unordered_set<U> ids;
    while(true){
        Record r{};Sz n=read_some(f.fd,r.data(),r.size());
        if(n<r.size()){out.tail=n;break;}
        check(get(r,0,4)==record_magic&&get(r,4,4)==1&&get(r,44,4)==crc32c(r.data(),44),"corrupt complete WAL record");
        check(get(r,8,8)==out.count+1,"non-contiguous LSN");
        U id=get(r,16,8),a=get(r,24,8),b=get(r,32,8);
        check(id!=0&&ids.insert(id).second&&a<keys&&b<keys&&a!=b&&get(r,40,4)==1,"invalid WAL transaction");
        check(out.balances[a]>0,"replay underflow");
        --out.balances[a];++out.balances[b];++out.count;
    }
    return out;
}
U checksum(const std::vector<U>& a){U h=1469598103934665603ULL;for(U x:a)h=(h^x)*1099511628211ULL;return h;}
struct Request{U id;Sz a,b;bool done=false;U lsn=0;};
class Log{
    FD file;
    std::mutex mutex;
    std::condition_variable cv,ack;
    std::deque<Request*> queue;
    bool stop=false;
    const std::string mode;
    const Sz limit,wait_us;
    std::thread worker;
    U lsn=0,flushes=0,largest=0,waited=0;
    std::vector<U> sync_lat,batch_sizes;
    void loop(){
        // All errors are fail-stop: never acknowledge a failed batch.
        std::vector<Request*> batch;batch.reserve(limit);
        std::vector<uint8_t> bytes;bytes.reserve(limit*record_size);
        Sz previous=1;
        while(true){
            {
                std::unique_lock lock(mutex);
                cv.wait(lock,[&]{return stop||!queue.empty();});
                if(queue.empty())break;
                Sz delay=mode=="group"?wait_us:mode=="adaptive"&&previous>=2?std::min<Sz>(wait_us,50):0;
                if(delay&&queue.size()<limit&&!stop){
                    ++waited;
                    cv.wait_until(lock,Clock::now()+std::chrono::microseconds(delay),[&]{return stop||queue.size()>=limit;});
                }
                batch.clear();
                while(!queue.empty()&&batch.size()<limit){batch.push_back(queue.front());queue.pop_front();}
            }
            bytes.clear();
            for(auto* r:batch){
                r->lsn=++lsn;auto rec=record(lsn,r->id,r->a,r->b);bytes.insert(bytes.end(),rec.begin(),rec.end());
            }
            write_all(file.fd,bytes.data(),bytes.size());
            U t=ns();sync_fd(file.fd);sync_lat.push_back(ns()-t);
            ++flushes;largest=std::max<U>(largest,batch.size());previous=batch.size();batch_sizes.push_back(previous);
            {
                std::lock_guard lock(mutex);
                for(auto* r:batch)r->done=true;
            }
            ack.notify_all();
        }
    }
public:
    Log(const std::filesystem::path& path,Sz keys,std::string policy,Sz cap,Sz delay):
        file(::open(path.c_str(),O_WRONLY|O_CREAT|O_EXCL|O_CLOEXEC,0600)),mode(std::move(policy)),limit(cap),wait_us(delay){
        init_file(file.fd,path,keys);
        worker=std::thread([this]{loop();});
    }
    U submit(U id,Sz a,Sz b){
        Request r{id,a,b};
        std::unique_lock lock(mutex);check(!stop,"closed log");queue.push_back(&r);cv.notify_one();
        ack.wait(lock,[&]{return r.done;});return r.lsn;
    }
    void finish(){
        {std::lock_guard lock(mutex);stop=true;}cv.notify_one();
        worker.join();file.close_checked();
    }
    U records()const{return lsn;}
    U flush_count()const{return flushes;}
    U max_batch()const{return largest;}
    U wait_count()const{return waited;}
    U sync_p99()const{return pct(sync_lat,990);}
    U batch_p50()const{return pct(batch_sizes,500);}
};
struct Client{std::vector<int64_t> delta;std::vector<U> lat;};
void benchmark(const std::string& mode,const std::filesystem::path& path,Sz clients,Sz ops,Sz keys,Sz cap,Sz delay,U seed){
    check(mode=="sync"||mode=="group"||mode=="adaptive","invalid policy");
    check(clients&&clients<=128&&ops>=16&&ops<=1000000&&clients*ops<=2000000&&keys>=2&&keys<=65536&&cap&&cap<=1024&&delay<=1000000,"invalid parameters");
    check(mode!="sync"||cap==1,"sync requires batch=1");
    Log log(path,keys,mode,cap,delay);
    std::vector<Client> results(clients);
    for(auto& c:results){c.delta.resize(keys);c.lat.reserve(ops/8+1);}
    U start=0;
    std::barrier gate(static_cast<std::ptrdiff_t>(clients+1),[&]() noexcept{start=ns();});
    std::vector<std::thread> threads;
    for(Sz c=0;c<clients;++c)threads.emplace_back([&,c]{
        std::mt19937_64 rng(seed+c+1);auto& out=results[c];gate.arrive_and_wait();
        for(Sz i=0;i<ops;++i){
            Sz a=rng()%keys,b=(a+1+rng()%(keys-1))%keys;
            U t=ns();check(log.submit(c*ops+i+1,a,b)!=0,"zero LSN");
            if(i%8==0)out.lat.push_back(ns()-t);
            --out.delta[a];++out.delta[b];
        }
    });
    gate.arrive_and_wait();for(auto& t:threads)t.join();
    U end=ns();log.finish();
    U replay_start=ns();auto replay=recover(path);U replay_ns=ns()-replay_start;
    U count=clients*ops;
    check(replay.count==count&&replay.tail==0&&log.records()==count,"replay count");
    for(Sz k=0;k<keys;++k){
        int64_t expected=initial;for(auto& c:results)expected+=c.delta[k];
        check(replay.balances[k]==U(expected),"replay balance mismatch");
    }
    check(std::filesystem::file_size(path)==header_size+record_size*count,"file length");
    std::vector<U> lat;for(auto& c:results)lat.insert(lat.end(),c.lat.begin(),c.lat.end());
    std::cout<<count<<','<<double(count)*1e9/double(end-start)<<','<<pct(lat,500)<<','<<pct(lat,990)<<','<<pct(lat,999)<<','<<lat.size()<<','<<log.flush_count()<<','<<double(count)/log.flush_count()<<','<<log.max_batch()<<','<<log.batch_p50()<<','<<log.sync_p99()<<','<<log.wait_count()<<','<<record_size*count<<','<<replay_ns<<','<<checksum(replay.balances)<<'\n';
}
// Deterministic crash points. Parent kills this process after observing READY.
void crash_fixture(const std::filesystem::path& path,const std::string& stage){
    check(stage=="partial"||stage=="before-sync"||stage=="after-sync"||stage=="after-ack","bad crash point");
    FD file(::open(path.c_str(),O_WRONLY|O_CREAT|O_EXCL|O_CLOEXEC,0600));
    init_file(file.fd,path,4);
    auto first=record(1,1,0,1);write_all(file.fd,first.data(),first.size());sync_fd(file.fd);
    std::cout<<"ACK 1\n"<<std::flush;
    auto second=record(2,2,2,3);
    write_all(file.fd,second.data(),stage=="partial"?17:second.size());
    if(stage=="after-sync"||stage=="after-ack")sync_fd(file.fd);
    if(stage=="after-ack")std::cout<<"ACK 2\n"<<std::flush;
    std::cout<<"READY\n"<<std::flush;
    for(;;)::pause();
}
void live_crash(const std::filesystem::path& path,const std::string& mode){
    check(mode=="sync"||mode=="group"||mode=="adaptive","bad crash policy");
    Log log(path,8,mode,mode=="sync"?1:16,100);
    std::mutex output;
    std::vector<std::thread> clients;
    for(Sz c=0;c<4;++c)clients.emplace_back([&,c]{
        for(U i=0;;++i){
            U id=4*i+c+1;Sz a=c,b=c+4;
            U lsn=log.submit(id,a,b);
            std::lock_guard g(output);
            std::cout<<"ACK "<<id<<' '<<lsn<<'\n'<<std::flush;
        }
    });
    for(auto& t:clients)t.join();
}
int main(int argc,char** argv)try{
    if(argc==2&&std::string(argv[1])=="--self-test"){
        const std::string s="123456789";check(crc32c(reinterpret_cast<const uint8_t*>(s.data()),s.size())==0xe3069283,"CRC32C check vector");
        std::cout<<"PASS CRC32C\n";return 0;
    }
    if(argc==3&&std::string(argv[1])=="recover"){
        auto r=recover(argv[2]);std::cout<<r.count<<','<<r.tail<<','<<checksum(r.balances)<<'\n';return 0;
    }
    if(argc==4&&std::string(argv[1])=="live-crash"){live_crash(argv[2],argv[3]);return 0;}
    if(argc==4&&std::string(argv[1])=="crash"){crash_fixture(argv[2],argv[3]);return 0;}
    check(argc==9,"mode path clients ops keys batch wait_us seed");
    benchmark(argv[1],argv[2],std::stoull(argv[3]),std::stoull(argv[4]),std::stoull(argv[5]),std::stoull(argv[6]),std::stoull(argv[7]),std::stoull(argv[8]));
    return 0;
}catch(const std::exception& e){std::cerr<<e.what()<<'\n';return 1;}
