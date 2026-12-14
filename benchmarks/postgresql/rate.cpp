// Rate-controlled embedded / socket RDB vs local PostgreSQL.
#include "rdb/sql.hpp"
#include <libpq-fe.h>
#include <atomic>
#include <barrier>
#include <chrono>
#include <charconv>
#include <filesystem>
#include <iostream>
#include <memory>
#include <random>
#include <stdexcept>
#include <thread>
#include <vector>
#include <algorithm>
#include <mutex>
#include <sys/resource.h>
#include <sys/socket.h>
#include <sys/wait.h>
#include <sys/prctl.h>
#include <sched.h>
#include <unistd.h>
#include <signal.h>
#include <cerrno>
#include <cstring>
#include <array>
#include <sstream>
#include <fstream>
using U=uint64_t;
using I=int64_t;
using Clock=std::chrono::steady_clock;
constexpr I initial=1000000000;
void check(bool ok,const char* msg){if(!ok)throw std::runtime_error(msg);}
struct Conflict:std::runtime_error{using std::runtime_error::runtime_error;};

void send_all(int fd,const void* ptr,size_t n){
    auto p=static_cast<const char*>(ptr);
    while(n){auto k=::send(fd,p,n,MSG_NOSIGNAL);if(k<0&&errno==EINTR)continue;check(k>0,"socket send");p+=k;n-=size_t(k);}
}
bool receive_all(int fd,void* ptr,size_t n){
    auto p=static_cast<char*>(ptr);size_t got=0;
    while(got<n){auto k=::recv(fd,p+got,n-got,0);if(k<0&&errno==EINTR)continue;if(k==0&&got==0)return false;check(k>0,"socket truncated/read error");got+=size_t(k);}
    return true;
}
constexpr uint32_t max_frame=65536;
void send_frame(int fd,const std::string& s){
    check(s.size()<=max_frame,"frame too large");uint32_t len=s.size();send_all(fd,&len,4);if(len)send_all(fd,s.data(),len);
}
bool recv_frame(int fd,std::string& s){
    uint32_t len=0;if(!receive_all(fd,&len,4))return false;
    check(len<=max_frame,"invalid frame length");s.resize(len);if(len)check(receive_all(fd,s.data(),len),"missing frame");return true;
}
std::string metrics_text(rdb::Metrics m){
    return std::to_string(m.wal_bytes)+" "+std::to_string(m.wal_syncs)+" "+std::to_string(m.checkpoint_bytes)+" "+std::to_string(m.checkpoints);
}
void serve(int fd,rdb::Engine& e){
    try{
        rdb::Session session(e);std::string sql;
        while(recv_frame(fd,sql)){
            std::string response;
            try{response="O"+(sql==".metrics"?metrics_text(e.metrics()):session.execute(sql));}
            catch(const std::runtime_error& x){response=(std::string(x.what())=="transaction conflict or capacity limit"?"C":"E")+std::string(x.what());}
            send_frame(fd,response);
        }
        ::close(fd);
    }catch(...){::_exit(2);}
}
// Benchmark-only forked server, private preconnected Unix stream sockets.
// No public listener or authentication surface; fork before any threads.
struct Server{
    pid_t pid=-1;std::vector<std::array<int,2>> pairs;
    Server(const std::string& dir,U count,U batch,U delay){
        pairs.reserve(count);
        try{
            for(U i=0;i<count;++i){std::array<int,2> f{};check(::socketpair(AF_UNIX,SOCK_STREAM|SOCK_CLOEXEC,0,f.data())==0,"socketpair");pairs.push_back(f);}
            pid=::fork();check(pid>=0,"fork");
            if(pid==0){
                try{
                    // Terminate on parent death (including runner timeout).
                    auto parent=::getppid();check(::prctl(PR_SET_PDEATHSIG,SIGKILL)==0&&parent!=1&&::getppid()==parent,"parent gone");
                    for(auto f:pairs)::close(f[0]);
                    {rdb::Engine engine(dir,{batch,delay,256});std::vector<std::thread> threads;
                     for(auto f:pairs)threads.emplace_back(serve,f[1],std::ref(engine));
                     for(auto& t:threads)t.join();}
                    ::_exit(0);
                }catch(...){::_exit(2);}
            }
            for(auto& f:pairs){::close(f[1]);f[1]=-1;}
        }catch(...){cleanup();throw;}
    }
    void close_channels(){for(auto& f:pairs)for(auto& fd:f)if(fd>=0){::close(fd);fd=-1;}}
    void cleanup(){close_channels();if(pid>0){::kill(pid,SIGKILL);int st;while(::waitpid(pid,&st,0)<0&&errno==EINTR){}pid=-1;}}
    ~Server(){cleanup();}
    void finish(){close_channels();int st=0;pid_t w;do{w=::waitpid(pid,&st,0);}while(w<0&&errno==EINTR);check(w==pid,"wait server");pid=-1;check(WIFEXITED(st)&&WEXITSTATUS(st)==0,"server failed");}
    int channel(size_t i)const{return pairs.at(i)[0];}
};
void check_pg_affinity(PGconn* pg){
    cpu_set_t self,remote;CPU_ZERO(&self);CPU_ZERO(&remote);
    check(::sched_getaffinity(0,sizeof(self),&self)==0&&::sched_getaffinity(PQbackendPID(pg),sizeof(remote),&remote)==0&&CPU_EQUAL(&self,&remote),"PG backend CPU affinity differs (local instance required)");
}
struct Client{
    int fd=-1;
    std::unique_ptr<rdb::Session> r;
    std::unique_ptr<PGconn,decltype(&PQfinish)> pg{nullptr,PQfinish};
    explicit Client(rdb::Engine* e,const std::string& schema,int socket=-1):fd(socket){
        if(e)r=std::make_unique<rdb::Session>(*e);
        else if(fd<0){
            pg.reset(PQconnectdb(""));
            check(pg&&PQstatus(pg.get())==CONNECTION_OK,"PG connection failed");check_pg_affinity(pg.get());
            exec("SET search_path TO "+schema);
            exec("SET synchronous_commit=on");
            exec("SET default_transaction_isolation='repeatable read'");
            check(exec("SHOW fsync",true)=="on"&&exec("SHOW full_page_writes",true)=="on"&&exec("SHOW synchronous_commit",true)=="on"&&exec("SHOW default_transaction_isolation",true)=="repeatable read","PG durability/isolation");
        }
    }
    std::string exec(const std::string& sql,bool scalar=false){
        if(r||fd>=0){
            std::string s;
            try{if(r)s=r->execute(sql);else{send_frame(fd,sql);check(recv_frame(fd,s)&&!s.empty(),"socket response");char status=s[0];s.erase(0,1);if(status=='C')throw Conflict(s);if(status!='O')throw std::runtime_error(s);}}
            catch(const std::runtime_error& ex){if(std::string(ex.what())=="transaction conflict or capacity limit")throw Conflict(ex.what());throw;}
            if(!scalar)return s;
            auto a=s.find('\n'),b=s.find('\n',a+1);
            check(a!=std::string::npos&&b!=std::string::npos&&s.substr(b+1)=="(1 rows)","RDB scalar shape");
            return s.substr(a+1,b-a-1);
        }
        std::unique_ptr<PGresult,decltype(&PQclear)> res(PQexec(pg.get(),sql.c_str()),PQclear);
        check(bool(res),"PG result missing");
        auto status=PQresultStatus(res.get());
        if(status!=PGRES_COMMAND_OK&&status!=PGRES_TUPLES_OK){
            auto code=PQresultErrorField(res.get(),PG_DIAG_SQLSTATE);
            if(code&&(std::string(code)=="40001"||std::string(code)=="40P01"))throw Conflict(code);
            throw std::runtime_error(PQresultErrorMessage(res.get()));
        }
        if(!scalar)return PQcmdStatus(res.get());
        check(status==PGRES_TUPLES_OK&&PQntuples(res.get())==1&&PQnfields(res.get())==1&&!PQgetisnull(res.get(),0,0),"PG scalar shape");
        return PQgetvalue(res.get(),0,0);
    }
    rdb::Metrics metrics(){std::istringstream in(exec(".metrics"));rdb::Metrics m{};check(bool(in>>m.wal_bytes>>m.wal_syncs>>m.checkpoint_bytes>>m.checkpoints),"metrics frame");return m;}
    I read(U k){auto s=exec("SELECT balance FROM accounts WHERE id = "+std::to_string(k)+";",true);I v=0;auto [p,ec]=std::from_chars(s.data(),s.data()+s.size(),v);check(ec==std::errc{}&&p==s.data()+s.size(),"invalid scalar");return v;}
    void update(U k,I v){auto s=exec("UPDATE accounts SET balance = "+std::to_string(v)+" WHERE id = "+std::to_string(k)+";");check(s=="UPDATE 1","update row count");}
    void abort(){if(pg)exec("ROLLBACK;");else{try{exec("ROLLBACK;");}catch(const std::runtime_error& e){if(std::string(e.what())!="no active transaction")throw;}}}
};
struct Proc{U ticks=0,rss=0;};
Proc sample_process(pid_t pid){
    std::ifstream f("/proc/"+std::to_string(pid)+"/stat");std::string line;check(bool(std::getline(f,line)),"cannot read process stat");
    auto end=line.rfind(')');check(end!=std::string::npos,"stat shape");
    std::istringstream in(line.substr(end+1));std::vector<std::string> fields;std::string v;while(in>>v)fields.push_back(v);
    check(fields.size()>21,"stat fields");return {std::stoull(fields[11])+std::stoull(fields[12]),std::stoull(fields[21])*static_cast<U>(::sysconf(_SC_PAGESIZE))/1024};
}
struct Op{U a;bool write;bool reverse;};
struct Sample{U ns,scheduled_ns,lag_ns;bool write,ok;};
struct Worker{std::unique_ptr<Client> client;std::vector<Op> trace;std::vector<Sample> samples;std::vector<I> deltas;};
int main(int argc,char** argv)try{
    check(argc==13,"engine dir schema clients duration_seconds keys hot write_pct seed batch delay_us offered_rate");
    std::string mode=argv[1],schema=argv[3];bool embedded=mode=="rdb",socket=mode=="socket",is_rdb=embedded||socket;check(is_rdb||mode=="pg","engine");
    check(schema.starts_with("rdb_conc_")&&std::all_of(schema.begin(),schema.end(),[](char c){return (c>='a'&&c<='z')||(c>='0'&&c<='9')||c=='_';}),"schema");
    U clients=std::stoull(argv[4]),duration=std::stoull(argv[5]),keys=std::stoull(argv[6]),hot=std::stoull(argv[7]),wp=std::stoull(argv[8]),seed=std::stoull(argv[9]),batch=std::stoull(argv[10]),delay=std::stoull(argv[11]),rate=std::stoull(argv[12]);
    check(clients>=1&&clients<=64&&duration>=1&&duration<=120&&rate>=clients&&rate<=100000&&rate*duration%clients==0,"schedule dimensions");U ops=rate*duration/clients;
    check(clients>=1&&clients<=64&&ops>=16&&ops<=100000&&keys>=2&&keys<=16384&&keys%2==0&&hot<=100&&wp<=100&&batch>=1&&batch<=1024&&delay<=1000000,"bounds");
    std::unique_ptr<rdb::Engine> engine;std::unique_ptr<Server> server;
    if(embedded)engine=std::make_unique<rdb::Engine>(argv[2],rdb::Options{batch,delay,256});
    if(socket)server=std::make_unique<Server>(argv[2],clients+1,batch,delay);
    Client admin(engine.get(),schema,socket?server->channel(clients):-1);
    admin.exec("CREATE TABLE accounts (id BIGINT PRIMARY KEY, balance BIGINT NOT NULL);");
    for(U k=0;k<keys;k++){if(k%128==0)admin.exec("BEGIN;");admin.exec("INSERT INTO accounts VALUES ("+std::to_string(k)+", "+std::to_string(initial)+");");if(k%128==127||k+1==keys)admin.exec("COMMIT;");}
    if(!is_rdb)admin.exec("ANALYZE;");
    std::vector<Worker> workers(clients);
    for(U i=0;i<clients;++i){
        auto& w=workers[i];w.client=std::make_unique<Client>(engine.get(),schema,socket?server->channel(i):-1);w.deltas.resize(keys);w.samples.reserve(ops);
        std::mt19937_64 rng(seed+i);
        for(U j=0;j<ops;++j){auto choice=rng(),k=rng(),wr=rng(),dir=rng();w.trace.push_back({2*(choice%100<hot?0:k%(keys/2)),wr%100<wp,bool(dir&1)});}
        // Same untimed warmup; no modifications.
        w.client->exec("BEGIN;");check(w.client->read(0)==initial,"warmup");w.client->exec("COMMIT;");
    }
    rdb::Metrics before{};if(is_rdb)before=embedded?engine->metrics():admin.metrics();
    struct rusage usage_before{},usage_after{};check(getrusage(RUSAGE_SELF,&usage_before)==0,"getrusage");
    auto wal_pos=[&](){auto s=admin.exec("SELECT pg_current_wal_insert_lsn();",true);auto slash=s.find('/');check(slash!=std::string::npos,"WAL LSN format");return (std::stoull(s.substr(0,slash),nullptr,16)<<32)+std::stoull(s.substr(slash+1),nullptr,16);};
    U pg_before=is_rdb?0:wal_pos();
    std::vector<pid_t> server_pids;
    if(socket)server_pids.push_back(server->pid);
    if(!is_rdb){server_pids.push_back(PQbackendPID(admin.pg.get()));for(auto& w:workers)server_pids.push_back(PQbackendPID(w.client->pg.get()));}
    auto sample_servers=[&](){Proc sum;for(auto pid:server_pids){auto x=sample_process(pid);sum.ticks+=x.ticks;sum.rss+=x.rss;}return sum;};
    auto server_before=sample_servers();
    auto start=Clock::now();
    std::barrier gate(static_cast<std::ptrdiff_t>(clients+1),[&]() noexcept{start=Clock::now()+std::chrono::milliseconds(10);});
    std::atomic<bool> failed=false;std::mutex errors;std::string error;
    std::vector<std::thread> threads;
    for(U i=0;i<clients;++i)threads.emplace_back([&,i]{
        auto& w=workers[i];
        gate.arrive_and_wait();
        try{
            for(U j=0;j<ops;++j){auto op=w.trace[j];
                if(failed.load())break;
                auto due=start+std::chrono::nanoseconds((j*clients+i)*1000000000ULL/rate);
                std::this_thread::sleep_until(due);
                auto begin=Clock::now();bool ok=true;
                try{
                    auto& c=*w.client;c.exec("BEGIN;");
                    I av=c.read(op.a),bv=c.read(op.a+1);check(av+bv==2*initial,"snapshot atomicity");
                    if(op.write){
                        I d=op.reverse?-1:1;
                        // Ascending lock order on both engines.
                        c.update(op.a,av-d);c.update(op.a+1,bv+d);
                    }
                    c.exec("COMMIT;");
                }catch(const Conflict&){ok=false;w.client->abort();check(op.write,"read-only abort");}
                auto finish=Clock::now();
                auto ns=std::chrono::duration_cast<std::chrono::nanoseconds>(finish-begin).count();
                auto scheduled=std::chrono::duration_cast<std::chrono::nanoseconds>(finish-due).count();
                auto lag=std::chrono::duration_cast<std::chrono::nanoseconds>(begin-due).count();
                check(lag>=0&&scheduled==ns+lag,"schedule accounting");
                w.samples.push_back({static_cast<U>(ns),static_cast<U>(scheduled),static_cast<U>(lag),op.write,ok});
                if(ok&&op.write){I d=op.reverse?-1:1;w.deltas[op.a]-=d;w.deltas[op.a+1]+=d;}
            }
        }catch(const std::exception& e){std::lock_guard l(errors);error=e.what();failed.store(true);}
    });
    gate.arrive_and_wait();for(auto& t:threads)t.join();
    U wall=std::chrono::duration_cast<std::chrono::nanoseconds>(Clock::now()-start).count();
    check(!failed,error.c_str());
    check(getrusage(RUSAGE_SELF,&usage_after)==0,"getrusage");
    auto server_after=sample_servers();
    U pg_after=is_rdb?0:wal_pos();
    auto micros=[](const timeval& t){return I(t.tv_sec)*1000000+I(t.tv_usec);};
    I cpu=micros(usage_after.ru_utime)+micros(usage_after.ru_stime)-micros(usage_before.ru_utime)-micros(usage_before.ru_stime);
    rdb::Metrics after{};if(is_rdb)after=embedded?engine->metrics():admin.metrics();
    U successful_writes=0;
    for(const auto& w:workers){check(w.samples.size()==ops,"sample count");for(auto s:w.samples)successful_writes+=s.write&&s.ok;}
    for(U k=0;k<keys;++k){I expected=initial;for(auto& w:workers)expected+=w.deltas[k];check(admin.read(k)==expected,"final committed delta oracle");}
    // Reopen the RDB only after destroying all session handles.
    std::vector<I> expected(keys,initial);for(U k=0;k<keys;++k)for(auto& w:workers)expected[k]+=w.deltas[k];
    if(is_rdb){
        for(auto& w:workers){w.client.reset();}
        admin.r.reset();engine.reset();if(socket)server->finish();
        rdb::Engine restored(argv[2]);Client c(&restored,schema);
        for(U k=0;k<keys;++k)check(c.read(k)==expected[k],"restart oracle");
        check(after.wal_bytes>=before.wal_bytes&&after.wal_syncs>=before.wal_syncs&&after.wal_syncs-before.wal_syncs<=successful_writes,"WAL counts");
    }
    std::cout<<"META,"<<wall<<','<<after.wal_bytes-before.wal_bytes<<','<<after.wal_syncs-before.wal_syncs<<','<<after.checkpoint_bytes-before.checkpoint_bytes<<','<<after.checkpoints-before.checkpoints<<','<<pg_after-pg_before<<','<<cpu<<','<<usage_after.ru_maxrss<<','<<server_after.ticks-server_before.ticks<<','<<server_after.rss<<','<<::sysconf(_SC_CLK_TCK)<<'\n';
    for(U i=0;i<clients;++i)for(U j=0;j<ops;++j){auto s=workers[i].samples[j];std::cout<<i<<','<<j<<','<<s.ns<<','<<s.scheduled_ns<<','<<s.lag_ns<<','<<s.write<<','<<s.ok<<'\n';}
    return 0;
}catch(const std::exception& e){std::cerr<<"FAIL "<<e.what()<<'\n';return 1;}
