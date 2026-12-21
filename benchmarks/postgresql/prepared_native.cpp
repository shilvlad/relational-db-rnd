#include "rdb/sql.hpp"
#include <algorithm>
#include <chrono>
#include <filesystem>
#include <iostream>
#include <stdexcept>
#include <string>
#include <unistd.h>
#include <vector>

using namespace rdb;
using Clock=std::chrono::steady_clock;
namespace {
void check(bool v,const char* msg){if(!v)throw std::runtime_error(msg);}
struct Temp {
    std::filesystem::path path;
    Temp(){char name[]="/tmp/rdb-plan-ablation-XXXXXX";auto* p=::mkdtemp(name);check(p,"mkdtemp failed");path=p;}
    ~Temp(){std::filesystem::remove_all(path);}
};
double run(bool cache,std::string_view workload,std::size_t ops){
    Temp dir;Engine e(dir.path);Session s(e,cache);
    s.execute("CREATE TABLE a (id BIGINT PRIMARY KEY,v BIGINT NOT NULL)");
    s.execute("CREATE INDEX a_v ON a (v)");
    s.execute("BEGIN");
    for(std::size_t i=0;i<256;++i)s.execute("INSERT INTO a VALUES ("+std::to_string(i)+","+std::to_string(i*2)+")");
    s.execute("COMMIT");
    auto point=s.prepare_wire("SELECT id,v FROM a WHERE id=$1");
    auto update=s.prepare_wire("UPDATE a SET v=$1 WHERE id=$2");
    auto insert=s.prepare_wire("INSERT INTO a VALUES ($1,$2),($3,$4)");
    check(point.plan&&update.plan&&insert.plan,"expected compiled plans");
    s.execute("BEGIN");
    std::chrono::nanoseconds elapsed{};
    for(std::size_t i=0;i<ops;++i){
        auto id=std::to_string((i*73)%256),v=std::to_string(i+1000);
        auto k1=std::to_string(256+i*2),k2=std::to_string(257+i*2);
        auto& prep=workload=="point"?point:workload=="update"?update:insert;
        WireValues values=workload=="point"?WireValues{id}:workload=="update"?WireValues{v,id}:WireValues{k1,v,k2,v};
        auto start=Clock::now();
        auto result=s.execute_prepared(prep,values);
        elapsed+=std::chrono::duration_cast<std::chrono::nanoseconds>(Clock::now()-start);
        if(workload=="point")check(result.rows==std::vector<WireValues>{{id,std::to_string(((i*73)%256)*2)}}&&result.tag=="SELECT 1","point oracle");
        else if(workload=="update")check(result.tag=="UPDATE 1","update tag");
        else check(result.tag=="INSERT 0 2","insert tag");
    }
    if(workload=="update"){
        for(std::size_t i=ops-std::min<std::size_t>(ops,256);i<ops;++i)
            check(s.execute_prepared(point,{std::to_string((i*73)%256)}).rows[0][1]==std::to_string(i+1000),"transaction update oracle");
    }else if(workload=="batch_insert"){
        check(s.execute_wire("SELECT count(*) FROM a").rows==std::vector<WireValues>{{std::to_string(256+ops*2)}},"transaction insert count");
        for(std::size_t i=0;i<ops;++i)
            for(unsigned j=0;j<2;++j){
                auto id=std::to_string(256+i*2+j);
                check(s.execute_prepared(point,{id}).rows==std::vector<WireValues>{{id,std::to_string(i+1000)}},"transaction insert oracle");
            }
    }
    s.execute("ROLLBACK");
    check(s.execute_wire("SELECT count(*) FROM a").rows==std::vector<WireValues>{{"256"}},"rollback count");
    for(std::size_t i=0;i<256;++i)
        check(s.execute_prepared(point,{std::to_string(i)}).rows==std::vector<WireValues>{{std::to_string(i),std::to_string(i*2)}},"rollback state");
    return double(elapsed.count())/ops;
}
}
int main(int argc,char** argv)try{
    auto ops=argc>1?std::stoull(argv[1]):2000;
    auto trials=argc>2?std::stoull(argv[2]):5;
    check(argc<=3&&ops>=1&&ops<=5000&&trials>=1&&trials<=30,"usage: rdb-prepared-native [ops 1..5000] [trials 1..30]");
    std::cout<<"Native Session execution in one rolled-back transaction (no TCP or durable commit in timer)\n";
    for(auto workload:{"point","update","batch_insert"}){
        std::vector<double> cached,generic;
        for(std::size_t t=0;t<trials;++t){
            if(t%2==0){cached.push_back(run(true,workload,ops));generic.push_back(run(false,workload,ops));}
            else{generic.push_back(run(false,workload,ops));cached.push_back(run(true,workload,ops));}
            std::cout<<"TRIAL "<<workload<<" "<<t<<" cache_ns="<<cached.back()<<" generic_ns="<<generic.back()<<"\n";
        }
        std::sort(cached.begin(),cached.end());std::sort(generic.begin(),generic.end());
        auto median=[](const auto& a){return (a[a.size()/2]+a[(a.size()-1)/2])/2;};
        std::cout<<"CASE "<<workload<<" cache_ns="<<median(cached)<<" generic_ns="<<median(generic)<<" speedup="<<median(generic)/median(cached)<<"\n";
    }
    std::cout<<"PASS native plan ablation tags, transaction state and rollback oracle\n";
}catch(const std::exception& e){std::cerr<<e.what()<<"\n";return 1;}
