#include "rdb/sql.hpp"
#include <iostream>
#include <charconv>
#include <stdexcept>
#include <string>
int main(int argc,char** argv){
    try{
        if(argc<2||argc%2!=0){std::cerr<<"usage: rdb-cli EXISTING_DATABASE_DIRECTORY [--checkpoint-every N] [--shards N] [--range-merge bounded|heap|paged] [--range-page N]\n";return 2;}
        rdb::Options opts;
        for(int i=2;i<argc;i+=2){
            std::string key=argv[i],n=argv[i+1];
            if(key=="--range-merge"){
                if(n=="heap")opts.range_merge=rdb::RangeMerge::heap;
                else if(n=="paged")opts.range_merge=rdb::RangeMerge::paged;
                else if(n=="bounded")opts.range_merge=rdb::RangeMerge::bounded;
                else throw std::runtime_error("invalid range merge");
                continue;
            }
            std::size_t value=0;
            auto [end,ec]=std::from_chars(n.data(),n.data()+n.size(),value);
            if(ec!=std::errc{}||end!=n.data()+n.size())throw std::runtime_error("invalid option value");
            if(key=="--checkpoint-every")opts.checkpoint_every=value;
            else if(key=="--shards")opts.shards=value;
            else if(key=="--range-page")opts.range_page=value;
            else throw std::runtime_error("invalid option");
        }
        rdb::Engine engine(argv[1],opts);rdb::Session session(engine);
        bool failed=false;std::string line;
        while(std::getline(std::cin,line)){
            if(line.find_first_not_of(" \t\r\n")==std::string::npos)continue;
            if(line==".metrics"){
                auto m=engine.metrics();
                std::cout<<"{\"wal_bytes\":"<<m.wal_bytes<<",\"wal_syncs\":"<<m.wal_syncs<<",\"checkpoint_bytes\":"<<m.checkpoint_bytes<<",\"checkpoints\":"<<m.checkpoints<<"}\n"<<std::flush;
                continue;
            }
            try{std::cout<<session.execute(line)<<'\n'<<std::flush;}
            catch(const std::exception& e){failed=true;std::cout<<"ERROR: "<<e.what()<<'\n'<<std::flush;}
        }
        return failed?1:0;
    }catch(const std::exception& e){std::cerr<<"FATAL: "<<e.what()<<'\n';return 2;}
}
