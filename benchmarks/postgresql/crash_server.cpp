// Private benchmark server: inherited Unix sockets only, no listener.
#include "rdb/sql.hpp"
#include <sys/socket.h>
#include <unistd.h>
#include <sys/prctl.h>
#include <signal.h>
#include <cerrno>
#include <cstdint>
#include <iostream>
#include <thread>
#include <vector>
#include <set>
#include <stdexcept>
#include <string>
void require(bool ok,const char* msg){if(!ok)throw std::runtime_error(msg);}
constexpr uint32_t cap=65536;
bool read_all(int fd,void* ptr,size_t n){
    auto p=static_cast<char*>(ptr);size_t got=0;
    while(got<n){auto r=::recv(fd,p+got,n-got,0);if(r<0&&errno==EINTR)continue;if(r==0&&got==0)return false;require(r>0,"truncated request");got+=size_t(r);}
    return true;
}
void write_all(int fd,const void* ptr,size_t n){
    auto p=static_cast<const char*>(ptr);
    while(n){auto r=::send(fd,p,n,MSG_NOSIGNAL);if(r<0&&errno==EINTR)continue;require(r>0,"send failed");p+=r;n-=size_t(r);}
}
void serve(rdb::Engine& e,int fd){
    try{
        rdb::Session s(e);uint32_t len=0;
        while(read_all(fd,&len,4)){
            require(len>0&&len<=cap,"request size");std::string q(len,'\0');
            require(read_all(fd,q.data(),len),"request missing");std::string out;
            try{
                if(q==".metrics"){auto m=e.metrics();out="O"+std::to_string(m.wal_bytes)+" "+std::to_string(m.wal_syncs)+" "+std::to_string(m.checkpoint_bytes)+" "+std::to_string(m.checkpoints);}
                else out="O"+s.execute(q);
            }catch(const std::exception& x){out="E"+std::string(x.what());}
            require(out.size()<=cap,"response size");len=out.size();write_all(fd,&len,4);write_all(fd,out.data(),len);
        }
        ::close(fd);
    }catch(...){::_exit(2);}
}
int main(int argc,char** argv)try{
    require(argc>=6&&argc<=70,"directory checkpoint batch wait_us fd...");
    auto parent=::getppid();require(::prctl(PR_SET_PDEATHSIG,SIGKILL)==0&&parent!=1&&::getppid()==parent,"parent gone");
    auto cp=std::stoull(argv[2]),batch=std::stoull(argv[3]),wait=std::stoull(argv[4]);
    require(batch>0&&batch<=64&&wait<=1000000,"batch/wait");
    std::set<int> fds;
    for(int i=5;i<argc;++i){int fd=std::stoi(argv[i]);require(fd>=3&&fds.insert(fd).second,"invalid fd");}
    rdb::Engine engine(argv[1],{batch,wait,cp});
    std::vector<std::thread> threads;
    try{for(auto fd:fds)threads.emplace_back(serve,std::ref(engine),fd);}
    catch(...){::_exit(2);}
    for(auto& t:threads)t.join();
    return 0;
}catch(const std::exception& e){std::cerr<<"FAIL "<<e.what()<<'\n';return 1;}
