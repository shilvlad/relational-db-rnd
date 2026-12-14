#include "rdb/engine.hpp"
#include <algorithm>
#include <filesystem>
#include <iostream>
#include <random>
#include <stdexcept>
#include <thread>
using namespace rdb;
void check(bool v,const char* m){if(!v)throw std::runtime_error(m);}
using Result=std::vector<std::pair<std::string,Blob>>;
Result oracle(const BlobWrites& model,const std::string& lo,const std::string& hi,bool rev,size_t limit){
    Result out;for(auto& [k,v]:model)if(k>=lo&&k<hi&&v)out.emplace_back(k,*v);
    if(rev)std::reverse(out.begin(),out.end());
    if(out.size()>limit)out.resize(limit);
    return out;
}
int main(int argc,char** argv)try{
    check(argc==2,"database parent");size_t comparisons=0;
    for(auto layout:{false,true})for(auto dirty:{false,true}){
        auto path=std::filesystem::path(argv[1])/(std::string(layout?"range":"hash")+(dirty?"-dirty":"-full"));
        std::filesystem::create_directory(path);
        Options o{16,0,32,4,RangeMerge::concat};o.dirty_gc=dirty;o.gc_budget=dirty?2:0;
        if(layout)o.split_keys={"b",std::string("b\xff",2),std::string("\xff",1)};
        BlobWrites initial;
        std::string ff(1,static_cast<char>(255));
        for(auto prefix:{std::string("a"),std::string("b"),std::string("b")+ff,ff}){
            initial[prefix]="";
            for(int i=0;i<64;++i)initial[prefix+char(i)]=std::string(i%17,char(i));
        }
        BlobWrites current=initial;
        {
            Engine e(path,o);{auto t=e.begin();t.apply_blob(initial);check(t.commit().ok,"seed");}
            auto old=e.begin();
            {auto t=e.begin();size_t i=0;for(auto& [k,v]:initial){(void)v;if(i%3==0){t.erase(k);current.erase(k);}else if(i%3==1){t.write_blob(k,"new");current[k]="new";}++i;}check(t.commit().ok,"update");}
            auto fresh=e.begin();BlobWrites overlay=current;size_t i=0;
            for(auto& [k,v]:initial){(void)v;if(i%11==0){fresh.erase(k);overlay.erase(k);}else if(i%11==1){fresh.write_blob(k,"private");overlay[k]="private";}++i;}
            fresh.write_blob("aa","private insert");overlay["aa"]="private insert";
            std::vector<std::string> bounds={"","a","b","b"+ff,ff,ff+ff};for(auto& [k,v]:initial){(void)v;bounds.push_back(k);}
            std::mt19937 rng(914);
            // GC and new publications happen during repeated historical scans.
            std::thread writer([&]{for(int j=0;j<128;++j){auto t=e.begin();t.write("outside",j);if(!t.commit().ok)std::terminate();}});
            bool good=true;
            for(int j=0;j<320;++j){auto lo=bounds[rng()%bounds.size()],hi=bounds[rng()%bounds.size()];for(bool rev:{false,true})for(size_t n:{0,1,3,16,128,1000}){
                good=good&&(old.range_blob(lo,hi,rev,n)==oracle(initial,lo,hi,rev,n));
                // 'outside' did not exist in either snapshot.
                good=good&&(fresh.range_blob(lo,hi,rev,n)==oracle(overlay,lo,hi,rev,n));comparisons+=2;
            }}
            writer.join();check(good,"range differential");fresh.rollback();old.rollback();
            auto t=e.begin();check(t.read("outside")==127,"writer delta");current["outside"]=std::string(1, char(127))+std::string(7,'\0');check(t.scan_blob("")==current,"final state");
        }
        {Engine e(path);auto t=e.begin();check(t.scan_blob("")==current,"reopen state");}
    }
    std::cout<<"PASS "<<comparisons<<" range comparisons, binary boundaries, private writes, concurrent GC and reopen\n";
    return 0;
}catch(const std::exception& e){std::cerr<<"FAIL "<<e.what()<<'\n';return 1;}
