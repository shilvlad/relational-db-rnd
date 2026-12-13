#include "rdb/sql.hpp"
#include <iostream>
#include <stdexcept>
#include <string>
int main(int argc,char** argv){
    try{
        if(argc!=2){std::cerr<<"usage: rdb-cli EXISTING_DATABASE_DIRECTORY\n";return 2;}
        rdb::Engine engine(argv[1]);rdb::Session session(engine);
        bool failed=false;std::string line;
        while(std::getline(std::cin,line)){
            if(line.find_first_not_of(" \t\r\n")==std::string::npos)continue;
            try{std::cout<<session.execute(line)<<'\n'<<std::flush;}
            catch(const std::exception& e){failed=true;std::cout<<"ERROR: "<<e.what()<<'\n'<<std::flush;}
        }
        return failed?1:0;
    }catch(const std::exception& e){std::cerr<<"FATAL: "<<e.what()<<'\n';return 2;}
}
