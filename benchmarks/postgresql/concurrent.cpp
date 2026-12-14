// Concurrent SQL comparison: native RDB Session vs PostgreSQL libpq.
#include "rdb/sql.hpp"
#include <libpq-fe.h>
#include <atomic>
#include <barrier>
#include <chrono>
#include <charconv>
#include <filesystem>
#include <fstream>
#include <cstdlib>
#include <iostream>
#include <memory>
#include <random>
#include <stdexcept>
#include <thread>
#include <vector>
#include <algorithm>
#include <mutex>
#include <sys/resource.h>
using U=uint64_t;
using I=int64_t;
using Clock=std::chrono::steady_clock;
constexpr I initial=1000000000;
void check(bool ok,const char* msg){if(!ok)throw std::runtime_error(msg);}
struct Conflict:std::runtime_error{using std::runtime_error::runtime_error;};
struct Client{
    std::unique_ptr<rdb::Session> r;
    std::unique_ptr<PGconn,decltype(&PQfinish)> pg{nullptr,PQfinish};
    explicit Client(rdb::Engine* e,const std::string& schema){
        if(e)r=std::make_unique<rdb::Session>(*e);
        else{
            pg.reset(PQconnectdb(""));
            check(pg&&PQstatus(pg.get())==CONNECTION_OK,"PG connection failed");
            exec("SET search_path TO "+schema);
            exec("SET synchronous_commit=on");
            exec("SET default_transaction_isolation='repeatable read'");
            check(exec("SHOW fsync",true)=="on"&&exec("SHOW full_page_writes",true)=="on"&&exec("SHOW synchronous_commit",true)=="on"&&exec("SHOW default_transaction_isolation",true)=="repeatable read","PG durability/isolation");
        }
    }
    std::string exec(const std::string& sql,bool scalar=false){
        if(r){
            std::string s;
            try{s=r->execute(sql);}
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
    I read(U k){auto s=exec("SELECT balance FROM accounts WHERE id = "+std::to_string(k)+";",true);I v=0;auto [p,ec]=std::from_chars(s.data(),s.data()+s.size(),v);check(ec==std::errc{}&&p==s.data()+s.size(),"invalid scalar");return v;}
    void update(U k,I v){auto s=exec("UPDATE accounts SET balance = "+std::to_string(v)+" WHERE id = "+std::to_string(k)+";");check(s=="UPDATE 1","update row count");}
    void abort(){if(pg)exec("ROLLBACK;");else{try{exec("ROLLBACK;");}catch(const std::runtime_error& e){if(std::string(e.what())!="no active transaction")throw;}}}
};
struct Op{U a;bool write;bool reverse;};
struct Sample{U ns;bool write,ok;};
struct Worker{std::unique_ptr<Client> client;std::vector<Op> trace;std::vector<Sample> samples;std::vector<I> deltas;};
int main(int argc,char** argv)try{
    check(argc==12,"engine dir schema clients ops keys hot write_pct seed batch delay_us");
    std::string mode=argv[1],schema=argv[3];bool is_rdb=mode=="rdb";check(is_rdb||mode=="pg","engine");
    check(schema.starts_with("rdb_conc_")&&std::all_of(schema.begin(),schema.end(),[](char c){return (c>='a'&&c<='z')||(c>='0'&&c<='9')||c=='_';}),"schema");
    U clients=std::stoull(argv[4]),ops=std::stoull(argv[5]),keys=std::stoull(argv[6]),hot=std::stoull(argv[7]),wp=std::stoull(argv[8]),seed=std::stoull(argv[9]),batch=std::stoull(argv[10]),delay=std::stoull(argv[11]);
    check(clients>=1&&clients<=64&&ops>=16&&ops<=100000&&keys>=2&&keys<=16384&&keys%2==0&&hot<=100&&wp<=100&&batch>=1&&batch<=1024&&delay<=1000000,"bounds");
    std::string profile=std::getenv("RDB_BENCH_PROFILE")?std::getenv("RDB_BENCH_PROFILE"):"";
    check(profile.empty()||profile=="baseline"||profile=="dirty"||profile=="background"||profile=="combined"||profile=="no-checkpoint","benchmark profile");
    rdb::Options options{batch,delay,256};
    options.profile_commits=!profile.empty();
    options.dirty_gc=profile=="dirty"||profile=="combined";
    options.background_checkpoint=profile=="background"||profile=="combined";
    options.idle_gc_ms=options.dirty_gc?10:0;
    if(profile=="no-checkpoint")options.checkpoint_every=0;
    std::unique_ptr<rdb::Engine> engine;if(is_rdb)engine=std::make_unique<rdb::Engine>(argv[2],options);
    Client admin(engine.get(),schema);
    admin.exec("CREATE TABLE accounts (id BIGINT PRIMARY KEY, balance BIGINT NOT NULL);");
    for(U k=0;k<keys;k++){if(k%128==0)admin.exec("BEGIN;");admin.exec("INSERT INTO accounts VALUES ("+std::to_string(k)+", "+std::to_string(initial)+");");if(k%128==127||k+1==keys)admin.exec("COMMIT;");}
    if(!is_rdb)admin.exec("ANALYZE;");
    std::vector<Worker> workers(clients);
    for(U i=0;i<clients;++i){
        auto& w=workers[i];w.client=std::make_unique<Client>(engine.get(),schema);w.deltas.resize(keys);w.samples.reserve(ops);
        std::mt19937_64 rng(seed+i);
        for(U j=0;j<ops;++j){auto choice=rng(),k=rng(),wr=rng(),dir=rng();w.trace.push_back({2*(choice%100<hot?0:k%(keys/2)),wr%100<wp,bool(dir&1)});}
        // Same untimed warmup; no modifications.
        w.client->exec("BEGIN;");check(w.client->read(0)==initial,"warmup");w.client->exec("COMMIT;");
    }
    rdb::Metrics before{};rdb::CommitProfile profile_before{};rdb::Diagnostics gc_before{};if(is_rdb){before=engine->metrics();profile_before=engine->commit_profile();gc_before=engine->diagnostics();}
    struct rusage usage_before{},usage_after{};check(getrusage(RUSAGE_SELF,&usage_before)==0,"getrusage");
    auto wal_pos=[&](){auto s=admin.exec("SELECT pg_current_wal_insert_lsn();",true);auto slash=s.find('/');check(slash!=std::string::npos,"WAL LSN format");return (std::stoull(s.substr(0,slash),nullptr,16)<<32)+std::stoull(s.substr(slash+1),nullptr,16);};
    U pg_before=is_rdb?0:wal_pos();
    auto start=Clock::now();
    std::barrier gate(static_cast<std::ptrdiff_t>(clients+1),[&]() noexcept{start=Clock::now();});
    std::atomic<bool> failed=false;std::mutex errors;std::string error;
    std::vector<std::thread> threads;
    for(auto& w:workers)threads.emplace_back([&w,&gate,&failed,&errors,&error]{
        gate.arrive_and_wait();
        try{
            for(auto op:w.trace){
                if(failed.load())break;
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
                auto ns=std::chrono::duration_cast<std::chrono::nanoseconds>(Clock::now()-begin).count();
                w.samples.push_back({static_cast<U>(ns),op.write,ok});
                if(ok&&op.write){I d=op.reverse?-1:1;w.deltas[op.a]-=d;w.deltas[op.a+1]+=d;}
            }
        }catch(const std::exception& e){std::lock_guard l(errors);error=e.what();failed.store(true);}
    });
    gate.arrive_and_wait();for(auto& t:threads)t.join();
    U wall=std::chrono::duration_cast<std::chrono::nanoseconds>(Clock::now()-start).count();
    check(!failed,error.c_str());
    check(getrusage(RUSAGE_SELF,&usage_after)==0,"getrusage");
    U pg_after=is_rdb?0:wal_pos();
    auto micros=[](const timeval& t){return I(t.tv_sec)*1000000+I(t.tv_usec);};
    I cpu=micros(usage_after.ru_utime)+micros(usage_after.ru_stime)-micros(usage_before.ru_utime)-micros(usage_before.ru_stime);
    rdb::Metrics after{};if(is_rdb)after=engine->metrics();
    if(is_rdb&&!profile.empty()){
        auto a=engine->commit_profile(),b=profile_before;
        auto gc=engine->diagnostics();
        std::ofstream out(std::filesystem::path(argv[2])/"commit-profile.csv");
        check(bool(out),"profile open");
        out<<"batches,requests,accepted,queue_ns,validation_ns,encode_ns,write_ns,sync_ns,install_ns,ack_ns,checkpoint_ns,background_checkpoint_ns,checkpoint_skipped,gc_visits,gc_ns,gc_pending\n";
        out<<a.batches-b.batches<<','<<a.requests-b.requests<<','<<a.accepted-b.accepted<<','<<a.queue_ns-b.queue_ns<<','<<a.validation_ns-b.validation_ns<<','<<a.encode_ns-b.encode_ns<<','<<a.write_ns-b.write_ns<<','<<a.sync_ns-b.sync_ns<<','<<a.install_ns-b.install_ns<<','<<a.ack_ns-b.ack_ns<<','<<a.checkpoint_ns-b.checkpoint_ns<<','<<a.background_checkpoint_ns-b.background_checkpoint_ns<<','<<a.checkpoint_skipped-b.checkpoint_skipped<<','<<gc.gc_visits-gc_before.gc_visits<<','<<gc.gc_ns-gc_before.gc_ns<<','<<gc.gc_pending<<'\n';
        out.close();check(bool(out),"profile write");
    }
    U successful_writes=0;
    for(const auto& w:workers){check(w.samples.size()==ops,"sample count");for(auto s:w.samples)successful_writes+=s.write&&s.ok;}
    for(U k=0;k<keys;++k){I expected=initial;for(auto& w:workers)expected+=w.deltas[k];check(admin.read(k)==expected,"final committed delta oracle");}
    // Reopen the RDB only after destroying all session handles.
    std::vector<I> expected(keys,initial);for(U k=0;k<keys;++k)for(auto& w:workers)expected[k]+=w.deltas[k];
    if(is_rdb){
        for(auto& w:workers){w.client.reset();}
        admin.r.reset();engine.reset();
        rdb::Engine restored(argv[2]);Client c(&restored,schema);
        for(U k=0;k<keys;++k)check(c.read(k)==expected[k],"restart oracle");
        check(after.wal_bytes>=before.wal_bytes&&after.wal_syncs>=before.wal_syncs&&after.wal_syncs-before.wal_syncs<=successful_writes,"WAL counts");
    }
    std::cout<<"META,"<<wall<<','<<after.wal_bytes-before.wal_bytes<<','<<after.wal_syncs-before.wal_syncs<<','<<after.checkpoint_bytes-before.checkpoint_bytes<<','<<after.checkpoints-before.checkpoints<<','<<pg_after-pg_before<<','<<cpu<<','<<usage_after.ru_maxrss<<'\n';
    for(U i=0;i<clients;++i)for(U j=0;j<ops;++j){auto s=workers[i].samples[j];std::cout<<i<<','<<j<<','<<s.ns<<','<<s.write<<','<<s.ok<<'\n';}
    return 0;
}catch(const std::exception& e){std::cerr<<"FAIL "<<e.what()<<'\n';return 1;}
