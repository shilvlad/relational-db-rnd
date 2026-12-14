// Deterministic visibility and recovery probe at install-partial.
#include "rdb/engine.hpp"
#include <iostream>
#include <stdexcept>
#include <string>
#include <thread>
#include <vector>
#include <unistd.h>
void check(bool ok,const char* message){if(!ok)throw std::runtime_error(message);}
rdb::Options options(bool partition){
    rdb::Options o{8,0,0,2};
    o.range_merge=rdb::RangeMerge::paged;o.range_page=1;
    if(partition)o.split_keys={"m"};
    o.dirty_gc=true;o.gc_budget=1;o.short_publish=true;
    o.split_snapshots=true;o.short_writer=true;o.targeted_ack=true;
    return o;
}
void verify(rdb::Engine::Transaction& t,const std::string& value){
    check(t.read_blob("a")==value&&t.read_blob("z")==value,"partial point snapshot");
    using Entry=std::pair<std::string,rdb::Blob>;
    check(t.range_blob("a","zz",false,2)==std::vector<Entry>{{"a",value},{"z",value}},"partial ordered snapshot");
    check(t.scan_blob("")==rdb::BlobWrites{{"a",value},{"z",value}},"partial full snapshot");
}
int main(int argc,char** argv)try{
    check(argc==4,"directory seed|pause|recover hash|partition");
    std::string mode=argv[2],layout=argv[3];check(layout=="hash"||layout=="partition","layout");
    auto o=options(layout=="partition");
    if(mode=="recover"){o.shards=1;o.split_keys.clear();}
    rdb::Engine e(argv[1],o);
    if(mode=="seed"){
        auto t=e.begin();t.write_blob("a","old");t.write_blob("z","old");check(t.commit().lsn==1,"seed commit");
    }else if(mode=="pause"){
        auto old=e.begin();verify(old,"old");
        std::thread writer([&]{auto t=e.begin();t.write_blob("a","new");t.write_blob("z","new");t.commit();});
        // Parent sends a byte only after the actual fault marker was emitted.
        // On any failure exit immediately rather than joining a paused writer.
        try{
            char c=0;check(::read(STDIN_FILENO,&c,1)==1&&c=='r',"control byte");
            check(e.lsn()==1&&e.live_keys()==2,"premature publication");
            auto fresh=e.begin();check(fresh.snapshot()==1,"future snapshot");
            verify(old,"old");verify(fresh,"old");
            std::cout<<"SNAPSHOT_OK\n"<<std::flush;
        }catch(const std::exception& x){std::cerr<<x.what()<<'\n'<<std::flush;::_exit(1);}
        writer.join();throw std::runtime_error("fault did not stop writer");
    }else if(mode=="recover"){
        check(e.lsn()==2&&e.live_keys()==2,"recovered LSN");
        auto t=e.begin();verify(t,"new");t.rollback();
        auto next=e.begin();next.write_blob("a","again");next.write_blob("z","again");check(next.commit().lsn==3,"append");
        auto final=e.begin();verify(final,"again");
    }else throw std::runtime_error("mode");
    return 0;
}catch(const std::exception& x){std::cerr<<"FAIL "<<x.what()<<'\n';return 1;}
