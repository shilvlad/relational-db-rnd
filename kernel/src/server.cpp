// Experimental PostgreSQL v3 simple-query endpoint, loopback only.
// No authentication, TLS, extended protocol, catalog compatibility or cancel.
#include "rdb/sql.hpp"
#include <arpa/inet.h>
#include <sys/socket.h>
#include <poll.h>
#include <netinet/tcp.h>
#include <unistd.h>
#include <cerrno>
#include <csignal>
#include <charconv>
#include <cctype>
#include <algorithm>
#include <atomic>
#include <cstring>
#include <iostream>
#include <memory>
#include <mutex>
#include <stdexcept>
#include <thread>
#include <vector>
#include <chrono>
using namespace rdb;
namespace {
volatile std::sig_atomic_t stopping=0;
void stop_signal(int){stopping=1;}
void require(bool v,const char* m){if(!v)throw std::runtime_error(m);}
struct FD{
    int fd;
    explicit FD(int n):fd(n){if(n<0)throw std::runtime_error(std::strerror(errno));}
    FD(const FD&)=delete;FD& operator=(const FD&)=delete;
    ~FD(){::close(fd);}
};
bool read_exact(int fd,char* p,size_t n){
    while(n){auto r=::recv(fd,p,n,0);if(r<0&&errno==EINTR)continue;if(r<=0)return false;p+=r;n-=static_cast<size_t>(r);}
    return true;
}
void send_all(int fd,const char* p,size_t n){
    while(n){auto r=::send(fd,p,n,MSG_NOSIGNAL);if(r<0&&errno==EINTR)continue;if(r<=0)throw std::runtime_error("socket write");p+=r;n-=static_cast<size_t>(r);}
}
void u16(std::string& b,uint16_t v){b+=char(v>>8);b+=char(v);}
void u32(std::string& b,uint32_t v){for(int i=3;i>=0;--i)b+=char(v>>(8*i));}
uint32_t get32(const std::string& b,size_t at){
    require(at<=b.size()&&b.size()-at>=4,"message length");
    uint32_t v=0;for(size_t i=0;i<4;++i)v=(v<<8)|static_cast<unsigned char>(b[at+i]);return v;
}
void cstr(std::string& b,const std::string& s){require(s.find('\0')==std::string::npos,"embedded NUL");b+=s;b+='\0';}
std::string take_cstr(const std::string& b,size_t& pos){
    auto end=b.find('\0',pos);require(end!=std::string::npos,"missing terminator");auto v=b.substr(pos,end-pos);pos=end+1;return v;
}
void msg(int fd,char type,const std::string& body){
    require(body.size()<=16*1024*1024,"response message too large");
    std::string frame(1,type);u32(frame,static_cast<uint32_t>(4+body.size()));frame+=body;
    send_all(fd,frame.data(),frame.size());
}
bool packet(int fd,std::string& body,uint32_t cap){
    std::string h(4,'\0');if(!read_exact(fd,h.data(),4))return false;
    auto length=get32(h,0);require(length>=4&&length<=cap+4,"packet length");body.resize(length-4);
    return read_exact(fd,body.data(),body.size());
}
void error(int fd,const std::string& code,const std::string& text){
    std::string b="S";cstr(b,"ERROR");b+='V';cstr(b,"ERROR");b+='C';cstr(b,code);b+='M';
    auto safe=text.substr(0,2048);std::replace(safe.begin(),safe.end(),'\0','?');cstr(b,safe);b+='\0';msg(fd,'E',b);
}
void ready(int fd,const Session& session,bool failed){msg(fd,'Z',std::string(1,failed?'E':session.in_transaction()?'T':'I'));}
void parameter(int fd,const std::string& k,const std::string& v){std::string b;cstr(b,k);cstr(b,v);msg(fd,'S',b);}
bool startup(int fd){
    for(int tries=0;tries<3;++tries){
        std::string body;if(!packet(fd,body,8192))return false;
        auto version=get32(body,0);
        if(version==80877103||version==80877104){require(body.size()==4,"negotiation length");send_all(fd,"N",1);continue;}
        if(version==80877102)return false; // CancelRequest unsupported.
        require(version==196608,"only protocol 3.0 supported");
        size_t pos=4;bool end=false;
        while(pos<body.size()){
            auto k=take_cstr(body,pos);if(k.empty()){end=true;break;}
            auto v=take_cstr(body,pos);
            if(k=="client_encoding")require(v=="UTF8"||v=="UTF-8","only UTF8 supported");
        }
        require(end&&pos==body.size(),"startup parameters");
        std::string auth;u32(auth,0);msg(fd,'R',auth);
        parameter(fd,"server_version","16.0"); // protocol compatibility, NOT engine identity
        parameter(fd,"server_encoding","UTF8");parameter(fd,"client_encoding","UTF8");
        parameter(fd,"standard_conforming_strings","on");parameter(fd,"integer_datetimes","on");
        parameter(fd,"DateStyle","ISO, MDY");parameter(fd,"TimeZone","UTC");
        return true;
    }
    return false;
}
std::string normalized(std::string s){
    auto trim=[&](){auto a=s.find_first_not_of(" \r\n\t"),b=s.find_last_not_of(" \r\n\t");s=a==std::string::npos?"":s.substr(a,b-a+1);};
    trim();if(!s.empty()&&s.back()==';'){s.pop_back();trim();}
    for(auto& c:s)c=static_cast<char>(std::tolower(static_cast<unsigned char>(c)));
    return s;
}
void result(int fd,const WireResult& r){
    if(!r.columns.empty()){
        require(r.columns.size()<=64,"column limit");
        std::string b;u16(b,static_cast<uint16_t>(r.columns.size()));
        for(const auto& c:r.columns){cstr(b,c.name);u32(b,0);u16(b,0);u32(b,c.oid);u16(b,static_cast<uint16_t>(c.size));u32(b,UINT32_MAX);u16(b,0);}
        msg(fd,'T',b);
        for(const auto& row:r.rows){
            require(row.size()==r.columns.size(),"row shape");b.clear();u16(b,static_cast<uint16_t>(row.size()));
            for(const auto& v:row){if(!v)u32(b,UINT32_MAX);else{require(v->size()<=16*1024*1024,"field limit");u32(b,static_cast<uint32_t>(v->size()));b+=*v;}}
            msg(fd,'D',b);
        }
    }
    std::string tag;cstr(tag,r.tag);msg(fd,'C',tag);
}
void serve(int fd,Engine& engine){
    Session session(engine);bool failed=false,extended_error=false;
    if(!startup(fd))return;
    ready(fd,session,failed);
    for(;;){
        char type;if(!read_exact(fd,&type,1))return;
        std::string body;if(!packet(fd,body,65537))return;
        if(type=='X')return;
        if(extended_error){if(type=='S'){extended_error=false;ready(fd,session,failed);}continue;}
        if(type!='Q'){
            if(type=='S'){ready(fd,session,failed);continue;}
            if(type=='H')continue;
            error(fd,"0A000","extended query protocol is not implemented");
            failed=session.in_transaction();extended_error=true;continue;
        }
        require(!body.empty()&&body.back()=='\0'&&body.find('\0')==body.size()-1,"malformed query");
        body.pop_back();auto norm=normalized(body);
        if(norm.empty()){msg(fd,'I',"");ready(fd,session,failed);continue;}
        try{
            if(failed){
                if(norm=="rollback"||norm=="commit"){
                    auto r=session.execute_wire("ROLLBACK;");result(fd,r);failed=false;
                }else error(fd,"25P02","current transaction is aborted; ROLLBACK required");
            }else{
                auto r=session.execute_wire(body);result(fd,r);
            }
        }catch(const std::exception& e){failed=session.in_transaction();error(fd,"XX000",e.what());}
        ready(fd,session,failed);
    }
}
size_t number(const char* s,size_t lo,size_t hi){
    size_t v=0;auto end=s+std::strlen(s);auto [p,ec]=std::from_chars(s,end,v);
    require(ec==std::errc{}&&p==end&&v>=lo&&v<=hi,"invalid numeric option");return v;
}
struct Connection{
    std::mutex mutex;int fd=-1;std::atomic<bool> done=false;std::thread thread;
    void shutdown(){std::lock_guard l(mutex);if(fd>=0)::shutdown(fd,SHUT_RDWR);}
};
}
int main(int argc,char** argv)try{
    require(argc>=2&&argc%2==0,"usage: rdb-server DATABASE_DIRECTORY [--port N] [--clients N] [--shards N] [--checkpoint-every N] [--idle-timeout-sec N]");
    size_t port=55433,max_clients=16,idle_timeout=60;Options options;
    for(int i=2;i<argc;i+=2){
        std::string k=argv[i];
        if(k=="--port")port=number(argv[i+1],0,65535);
        else if(k=="--clients")max_clients=number(argv[i+1],1,64);
        else if(k=="--shards")options.shards=number(argv[i+1],1,64);
        else if(k=="--checkpoint-every")options.checkpoint_every=number(argv[i+1],0,1000000000);
        else if(k=="--idle-timeout-sec")idle_timeout=number(argv[i+1],1,3600);
        else throw std::runtime_error("unknown server option");
    }
    std::signal(SIGINT,stop_signal);std::signal(SIGTERM,stop_signal);std::signal(SIGPIPE,SIG_IGN);
    Engine engine(argv[1],options);
    FD listener(::socket(AF_INET,SOCK_STREAM|SOCK_CLOEXEC,0));int reuse=1;
    require(::setsockopt(listener.fd,SOL_SOCKET,SO_REUSEADDR,&reuse,sizeof(reuse))==0,"setsockopt");
    sockaddr_in address{};address.sin_family=AF_INET;address.sin_addr.s_addr=htonl(INADDR_LOOPBACK);address.sin_port=htons(static_cast<uint16_t>(port));
    require(::bind(listener.fd,reinterpret_cast<sockaddr*>(&address),sizeof(address))==0,"bind loopback failed");
    require(::listen(listener.fd,static_cast<int>(max_clients))==0,"listen failed");
    socklen_t address_len=sizeof(address);
    require(::getsockname(listener.fd,reinterpret_cast<sockaddr*>(&address),&address_len)==0,"getsockname");
    std::cout<<"RDB experimental trust-only server on 127.0.0.1:"<<ntohs(address.sin_port)<<std::endl;
    std::vector<std::unique_ptr<Connection>> connections;connections.reserve(max_clients);
    auto reap=[&]{
        for(auto i=connections.begin();i!=connections.end();){
            if((*i)->done.load()){(*i)->thread.join();i=connections.erase(i);}else ++i;
        }
    };
    try{
        while(!stopping){
            reap();pollfd p{listener.fd,POLLIN,0};int n=::poll(&p,1,200);
            if(n<0&&errno==EINTR)continue;
            require(n>=0,"poll failed");if(!n)continue;
            require(p.revents&POLLIN,"listener error");
            int fd=::accept4(listener.fd,nullptr,nullptr,SOCK_CLOEXEC);
            if(fd<0&&errno==EINTR)continue;
            require(fd>=0,"accept failed");
            if(connections.size()>=max_clients){::close(fd);continue;}
            // Bound stalled reads/writes. This is a per-socket I/O timeout,
            // not a query deadline or total-frame deadline.
            timeval timeout{static_cast<time_t>(idle_timeout),0};
            if(::setsockopt(fd,SOL_SOCKET,SO_RCVTIMEO,&timeout,sizeof(timeout))!=0||
               ::setsockopt(fd,SOL_SOCKET,SO_SNDTIMEO,&timeout,sizeof(timeout))!=0){::close(fd);continue;}
            int nodelay=1;
            if(::setsockopt(fd,IPPROTO_TCP,TCP_NODELAY,&nodelay,sizeof(nodelay))!=0){::close(fd);continue;}
            auto c=std::make_unique<Connection>();c->fd=fd;auto* ptr=c.get();
            try{
                c->thread=std::thread([ptr,&engine]{
                    try{serve(ptr->fd,engine);}catch(const std::exception& e){try{error(ptr->fd,"08P01",e.what());}catch(...){}}
                    {std::lock_guard l(ptr->mutex);::close(ptr->fd);ptr->fd=-1;}
                    ptr->done.store(true);
                });
            }catch(...){::close(fd);throw;}
            connections.push_back(std::move(c));
        }
    }catch(...){for(auto& c:connections)c->shutdown();for(auto& c:connections)c->thread.join();throw;}
    for(auto& c:connections)c->shutdown();
    for(auto& c:connections)c->thread.join();
    return 0;
}catch(const std::exception& e){std::cerr<<"FATAL: "<<e.what()<<'\n';return 2;}
