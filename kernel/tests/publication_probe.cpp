// Deterministic visibility probe while the durable writer is paused after
// installing the first future-LSN version. Run only in a disposable DB.
#include "rdb/engine.hpp"
#include <cstdlib>
#include <iostream>
#include <stdexcept>
#include <string>
#include <thread>
#include <vector>
#include <unistd.h>
using namespace rdb;
void check(bool v,const char* m){if(!v)throw std::runtime_error(m);}
void snapshot(Engine::Transaction& t,Value expected){
    check(t.read("a")==expected&&t.read("z")==expected,"partial point visibility");
    auto scan=t.scan("");check(scan==Writes{{"a",expected},{"z",expected}},"partial scan visibility");
    auto asc=t.range_blob("a","zz",false,2),desc=t.range_blob("a","zz",true,2);
    check(asc.size()==2&&desc.size()==2&&asc[0].first=="a"&&asc[1].first=="z"&&desc[0]==asc[1]&&desc[1]==asc[0]&&t.read_blob("a")==asc[0].second&&t.read_blob("z")==asc[1].second,"partial ordered range");
}
Options config(const std::string& mode){
    Options o{16,0,0,2};
    o.split_keys={"m"};o.range_page=1;
    o.range_merge=mode=="heap"?RangeMerge::heap:mode=="paged"?RangeMerge::paged:RangeMerge::bounded;
    o.dirty_gc=true;o.gc_budget=1;o.short_publish=true;o.split_snapshots=true;o.short_writer=true;o.targeted_ack=true;
    return o;
}
int main(int argc,char** argv)try{
    check(argc==4,"directory seed|probe|recover bounded|heap|paged");
    std::string action=argv[2],merge=argv[3];
    check(merge=="bounded"||merge=="heap"||merge=="paged","merge mode");
    if(action=="seed"){
        Engine e(argv[1],config(merge));auto t=e.begin();
        t.write("a",10);t.write("z",10);check(t.commit().ok&&e.lsn()==1,"fixture");
        return 0;
    }
    if(action=="recover"){
        Engine e(argv[1],config(merge));auto t=e.begin();
        check(e.lsn()==2&&e.live_keys()==2,"recovered LSN");snapshot(t,11);
        t.write("a",12);t.write("z",12);check(t.commit().ok&&e.lsn()==3,"post-recovery append");
        auto n=e.begin();snapshot(n,12);std::cout<<"PASS recovered durable batch and append\n";return 0;
    }
    check(action=="probe","action");
    Engine e(argv[1],config(merge));
    auto old=e.begin();snapshot(old,10);check(e.lsn()==1,"initial LSN");
    // RDB_FAULT is set by the parent before process startup. This child
    // must not change its environment after engine threads have started.
    std::thread writer([&]{
        try{
            auto t=e.begin();t.write("a",11);t.write("z",11);
            (void)t.commit(); // install-partial must never return
        }catch(...){}
        std::cerr<<"FAIL writer returned before crash\n";std::_Exit(3);
    });
    try{
        std::string command;
        check(bool(std::getline(std::cin,command))&&command=="probe","parent protocol");
        // Parent sends probe ONLY after it has seen FAULT install-partial.
        // Old and newly registered snapshots must both use LSN 1.
        check(e.lsn()==1&&e.live_keys()==2,"published before complete install");
        snapshot(old,10);
        auto fresh=e.begin();check(fresh.snapshot()==1,"new snapshot advanced");
        snapshot(fresh,10);
        std::cout<<"PASS old and fresh snapshots before publication\n"<<std::flush;
        // Never join the intentionally stopped coordinator. Parent kills us
        // after checking the oracle and then launches a fresh recovery.
        for(;;)::pause();
    }catch(const std::exception& x){std::cerr<<"FAIL "<<x.what()<<'\n';std::_Exit(4);}
}catch(const std::exception& e){std::cerr<<"FAIL "<<e.what()<<'\n';return 1;}
