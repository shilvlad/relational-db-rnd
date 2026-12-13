#include "rdb/sql.hpp"
#include <iostream>
#include <charconv>
#include <stdexcept>
#include <string>
int main(int argc,char** argv){
    try{
        if(argc!=2&&argc!=4){std::cerr<<"usage: rdb-cli EXISTING_DATABASE_DIRECTORY [--checkpoint-every N]\n";return 2;}
        rdb::Options opts;
        if(argc==4){
            if(std::string(argv[2])!="--checkpoint-every")throw std::runtime_error("invalid option");
            std::string n=argv[3];auto [end,ec]=std::from_chars(n.data(),n.data()+n.size(),opts.checkpoint_every);
            if(ec!=std::errc{}||end!=n.data()+n.size())throw std::runtime_error("invalid checkpoint interval");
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
