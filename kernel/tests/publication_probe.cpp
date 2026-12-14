// Deterministic visibility probe while the durable writer is paused after
// installing the first future-LSN version. Run only in a disposable DB.
#include "rdb/engine.hpp"
#include <algorithm>
#include <cstdlib>
#include <iostream>
#include <stdexcept>
#include <string>
#include <thread>
#include <vector>
#include <unistd.h>
using namespace rdb;
void check(bool v,const char* m){if(!v)throw std::runtime_error(m);}
void snapshot(Engine::Transaction& t,const Writes& expected){
    check(t.scan("")==expected,"partial scan visibility");
    for(const auto& k:{"a","a0","z"}){
        auto i=expected.find(k);
        check(t.read(k)==(i==expected.end()?std::optional<Value>{}:i->second),"partial point visibility");
    }
    std::vector<std::pair<std::string,Blob>> want;
    for(const auto& [k,v]:expected){
        (void)v;
        auto b=t.read_blob(k);check(b.has_value(),"snapshot payload");
        want.emplace_back(k,*b);
    }
    check(t.range_blob("a","zz",false,10)==want,"partial ASC range visibility");
    std::reverse(want.begin(),want.end());
    check(t.range_blob("a","zz",true,10)==want,"partial DESC range visibility");
}
Options config(const std::string& mode){
    Options o{16,0,0,2};
    o.split_keys={"m"};o.range_page=1;
    o.range_merge=mode=="heap"?RangeMerge::heap:mode=="paged"?RangeMerge::paged:RangeMerge::bounded;
    o.dirty_gc=true;o.gc_budget=1;o.short_publish=true;o.split_snapshots=true;o.short_writer=true;o.targeted_ack=true;
    return o;
}
int main(int argc,char** argv)try{
    check(argc==5,"directory seed|probe|recover bounded|heap|paged update|insert|delete");
    std::string action=argv[2],merge=argv[3],scenario=argv[4];
    check(merge=="bounded"||merge=="heap"||merge=="paged","merge mode");
    check(scenario=="update"||scenario=="insert"||scenario=="delete","scenario");
    const Writes before{{"a",10},{"z",10}};
    Writes after=before;
    after["z"]=11;
    if(scenario=="update")after["a"]=11;
    if(scenario=="insert")after["a0"]=11;
    if(scenario=="delete")after.erase("a");
    if(action=="seed"){
        Engine e(argv[1],config(merge));auto t=e.begin();
        t.write("a",10);t.write("z",10);check(t.commit().ok&&e.lsn()==1,"fixture");
        return 0;
    }
    if(action=="recover"){
        Engine e(argv[1],config(merge));auto t=e.begin();
        check(e.lsn()==2&&e.live_keys()==after.size(),"recovered LSN and live count");snapshot(t,after);
        t.write("z",12);check(t.commit().ok&&e.lsn()==3,"post-recovery append");
        after["z"]=12;auto n=e.begin();snapshot(n,after);
        std::cout<<"PASS recovered durable batch and append\n";return 0;
    }
    check(action=="probe","action");
    Engine e(argv[1],config(merge));
    auto old=e.begin();snapshot(old,before);check(e.lsn()==1,"initial LSN");
    // RDB_FAULT is set by the parent before process startup. This child
    // must not change its environment after engine threads have started.
    std::thread writer([&]{
        try{
            auto t=e.begin();
            if(scenario=="update")t.write("a",11);
            if(scenario=="insert")t.write("a0",11);
            if(scenario=="delete")t.erase("a");
            t.write("z",11);
            (void)t.commit(); // install-partial must never return
        }catch(...){}
        std::cerr<<"FAIL writer returned before crash\n";std::_Exit(3);
    });
    try{
        std::string command;
        check(bool(std::getline(std::cin,command))&&command=="probe","parent protocol");
        // Parent sends probe ONLY after it has seen FAULT install-partial.
        // Old and newly registered snapshots must both use LSN 1.
        check(e.lsn()==1&&e.live_keys()==before.size(),"published before complete install");
        snapshot(old,before);
        auto fresh=e.begin();check(fresh.snapshot()==1,"new snapshot advanced");
        snapshot(fresh,before);
        std::cout<<"PASS old and fresh snapshots before publication\n"<<std::flush;
        // Never join the intentionally stopped coordinator. Parent kills us
        // after checking the oracle and then launches a fresh recovery.
        for(;;)::pause();
    }catch(const std::exception& x){std::cerr<<"FAIL "<<x.what()<<'\n';std::_Exit(4);}
}catch(const std::exception& e){std::cerr<<"FAIL "<<e.what()<<'\n';return 1;}
