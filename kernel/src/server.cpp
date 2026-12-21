// Experimental PostgreSQL v3 simple and extended-query endpoint, loopback only.
// No authentication, TLS, catalog compatibility or cancel.
#include "rdb/sql.hpp"
#include <arpa/inet.h>
#include <sys/socket.h>
#include <poll.h>
#include <netinet/tcp.h>
#include <unistd.h>
#include <cerrno>
#include <csignal>
#include <charconv>
#include <bit>
#include <map>
#include <limits>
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
struct Input{
    const std::string& b;size_t pos=0;
    uint16_t short_int(){require(b.size()-pos>=2,"truncated int16");auto v=(uint16_t(static_cast<unsigned char>(b[pos]))<<8)|static_cast<unsigned char>(b[pos+1]);pos+=2;return static_cast<uint16_t>(v);}
    uint32_t int32(){auto v=get32(b,pos);pos+=4;return v;}
    std::string str(){return take_cstr(b,pos);}
    std::string name(){auto n=str();require(n.size()<=128,"object name limit");return n;}
    std::string bytes(size_t n){require(n<=b.size()-pos,"truncated parameter");auto v=b.substr(pos,n);pos+=n;return v;}
    void end(){require(pos==b.size(),"trailing message bytes");}
};
bool supported_binary(uint32_t oid){return oid==16||oid==20||oid==23||oid==25||oid==1043;}
std::string binary_parameter(uint32_t oid,const std::string& v){
    if(oid==25||oid==1043){require(v.find('\0')==std::string::npos,"NUL in TEXT parameter");return v;}
    if(oid==16){require(v.size()==1&&(v[0]==0||v[0]==1),"invalid binary BOOLEAN");return v[0]?"true":"false";}
    require((oid==20&&v.size()==8)||(oid==23&&v.size()==4),"invalid binary integer");
    uint64_t bits=0;for(unsigned char c:v)bits=(bits<<8)|c;
    return oid==20?std::to_string(std::bit_cast<int64_t>(bits)):std::to_string(std::bit_cast<int32_t>(static_cast<uint32_t>(bits)));
}
std::string binary_result(uint32_t oid,const std::string& v){
    if(oid==25||oid==1043)return v;
    if(oid==16){require(v=="t"||v=="f","invalid BOOLEAN result");return std::string(1,v=="t"?1:0);}
    require(oid==20||oid==23,"unsupported binary result type");
    int64_t n=0;auto [p,ec]=std::from_chars(v.data(),v.data()+v.size(),n);
    require(ec==std::errc{}&&p==v.data()+v.size(),"invalid integer result");
    if(oid==23)require(n>=INT32_MIN&&n<=INT32_MAX,"INTEGER result out of range");
    std::string b;auto bits=std::bit_cast<uint64_t>(n);
    for(int i=oid==20?7:3;i>=0;--i)b+=char(bits>>(8*i));
    return b;
}
std::vector<uint16_t> read_formats(Input& in){
    auto n=in.short_int();require(n<=256,"format count limit");std::vector<uint16_t> f;
    while(n--){auto v=in.short_int();require(v<=1,"unsupported format code");f.push_back(v);}
    return f;
}
uint16_t format_at(const std::vector<uint16_t>& f,size_t i){return f.empty()?0:f.size()==1?f[0]:f[i];}
void describe(int fd,const std::vector<WireColumn>& cols,const std::vector<uint16_t>& formats={}){
    if(cols.empty()){msg(fd,'n',"");return;}
    require(cols.size()<=64,"column limit");
    std::string b;u16(b,static_cast<uint16_t>(cols.size()));
    for(size_t i=0;i<cols.size();++i){
        const auto& c=cols[i];cstr(b,c.name);u32(b,0);u16(b,0);u32(b,c.oid);u16(b,static_cast<uint16_t>(c.size));u32(b,UINT32_MAX);u16(b,format_at(formats,i));
    }
    msg(fd,'T',b);
}
void result(int fd,const WireResult& r,bool metadata=true,const std::vector<uint16_t>& formats={}){
    if(!r.columns.empty()){
        if(metadata)describe(fd,r.columns,formats);
        std::string b;
        for(const auto& row:r.rows){
            require(row.size()==r.columns.size(),"row shape");b.clear();u16(b,static_cast<uint16_t>(row.size()));
            for(size_t i=0;i<row.size();++i){
                const auto& v=row[i];if(!v)u32(b,UINT32_MAX);
                else{auto value=format_at(formats,i)?binary_result(r.columns[i].oid,*v):*v;require(value.size()<=16*1024*1024,"field limit");u32(b,static_cast<uint32_t>(value.size()));b+=value;}
            }
            msg(fd,'D',b);
        }
    }
    std::string tag;cstr(tag,r.tag);msg(fd,'C',tag);
}
struct Portal{
    std::shared_ptr<WirePreparation> prep;
    WireValues values;
    std::vector<uint16_t> formats;
    bool executed=false;
};
constexpr size_t max_objects=32;
void serve(int fd,Engine& engine,bool plan_cache){
    Session session(engine,plan_cache);bool failed=false,extended_error=false,cycle=false;
    std::map<std::string,std::shared_ptr<WirePreparation>> statements;
    std::map<std::string,Portal> portals;
    auto close_statement=[&](const std::string& name){
        auto it=statements.find(name);if(it==statements.end())return;
        for(auto p=portals.begin();p!=portals.end();){
            if(p->second.prep==it->second)p=portals.erase(p);else ++p;
        }
        statements.erase(it);
    };
    if(!startup(fd))return;
    ready(fd,session,failed);
    for(;;){
        char type;if(!read_exact(fd,&type,1))return;
        std::string body;if(!packet(fd,body,65537))return;
        if(type=='X')return;
        if(type=='S'){
            require(body.empty(),"malformed Sync");
            try{session.finish_wire_cycle(!extended_error);}
            catch(const std::exception& e){error(fd,"40001",e.what());}
            if(!session.in_transaction()||extended_error)portals.clear();
            extended_error=false;cycle=false;ready(fd,session,failed);continue;
        }
        if(extended_error)continue;
        if(type=='H'){require(body.empty(),"malformed Flush");continue;} // all sends are immediate
        if(type=='Q'&&!cycle){
            require(!body.empty()&&body.back()=='\0'&&body.find('\0')==body.size()-1,"malformed query");
            close_statement("");portals.erase("");
            body.pop_back();auto norm=normalized(body);
            if(norm.empty()){msg(fd,'I',"");ready(fd,session,failed);continue;}
            try{
                if(failed){
                    if(norm=="rollback"||norm=="commit"){
                        auto r=session.execute_wire("ROLLBACK;");result(fd,r);failed=false;
                    }else error(fd,"25P02","current transaction is aborted; ROLLBACK required");
                }else{auto r=session.execute_wire(body);result(fd,r);}
            }catch(const std::exception& e){failed=session.in_transaction();error(fd,"XX000",e.what());}
            if(!session.in_transaction())portals.clear();
            ready(fd,session,failed);continue;
        }
        cycle=true;
        try{
            Input in{body};
            if(type=='P'){
                auto name=in.name(),sql=in.str();auto n=in.short_int();require(n<=256,"parameter count limit");
                std::vector<uint32_t> oids;while(n--)oids.push_back(in.int32());in.end();
                require(name.empty()||!statements.contains(name),"prepared statement already exists");
                require(statements.contains(name)||statements.size()<max_objects,"prepared statement limit");
                auto norm=normalized(sql);require(!norm.empty(),"empty prepared query unsupported");
                require(!failed||norm=="rollback"||norm=="commit","current transaction is aborted");
                session.start_wire_cycle();
                auto prep=std::make_shared<WirePreparation>(session.prepare_wire(sql,std::move(oids)));
                if(name.empty())close_statement("");
                statements.emplace(name,std::move(prep));
                msg(fd,'1',"");
            }else if(type=='B'){
                auto name=in.name(),stmt=in.name();auto it=statements.find(stmt);
                require(it!=statements.end(),"unknown prepared statement");
                require(name.empty()||!portals.contains(name),"portal already exists");
                require(portals.contains(name)||portals.size()<max_objects,"portal limit");
                auto formats=read_formats(in);auto n=in.short_int();
                require(n==it->second->parameter_types.size(),"parameter count mismatch");
                require(formats.size()<=1||formats.size()==n,"parameter format count mismatch");
                Portal portal{it->second,{},{},false};
                for(size_t i=0;i<n;++i){
                    auto len=in.int32();if(len==UINT32_MAX){portal.values.emplace_back();continue;}
                    require(len<=max_blob_bytes,"parameter size limit");auto v=in.bytes(len);
                    if(format_at(formats,i))v=binary_parameter(portal.prep->parameter_types[i],v);
                    else require(v.find('\0')==std::string::npos,"NUL in text-format parameter");
                    portal.values.emplace_back(std::move(v));
                }
                portal.formats=read_formats(in);in.end();
                const auto& cols=portal.prep->columns;
                require(portal.formats.size()<=1||portal.formats.size()==cols.size(),"result format count mismatch");
                for(size_t i=0;i<cols.size();++i)require(!format_at(portal.formats,i)||supported_binary(cols[i].oid),"unsupported binary result type");
                portals.insert_or_assign(name,std::move(portal));msg(fd,'2',"");
            }else if(type=='D'){
                auto kind=in.bytes(1);auto name=in.name();in.end();
                if(kind=="S"){
                    auto it=statements.find(name);require(it!=statements.end(),"unknown prepared statement");
                    std::string b;u16(b,static_cast<uint16_t>(it->second->parameter_types.size()));
                    for(auto oid:it->second->parameter_types)u32(b,oid);
                    msg(fd,'t',b);describe(fd,it->second->columns);
                }else{
                    require(kind=="P","invalid Describe type");auto it=portals.find(name);require(it!=portals.end(),"unknown portal");
                    describe(fd,it->second.prep->columns,it->second.formats);
                }
            }else if(type=='E'){
                auto name=in.name();auto limit=in.int32();in.end();
                require(limit==0,"partial portal execution unsupported");
                auto it=portals.find(name);require(it!=portals.end(),"unknown portal");auto& portal=it->second;
                require(!portal.executed,"portal already executed; Bind again");
                auto norm=normalized(portal.prep->sql);
                if(failed){
                    require(norm=="rollback"||norm=="commit","current transaction is aborted; ROLLBACK required");
                    auto r=session.execute_wire("ROLLBACK;");result(fd,r,false,portal.formats);failed=false;
                }else{
                    session.start_wire_cycle();
                    auto r=session.execute_prepared(*portal.prep,portal.values);result(fd,r,false,portal.formats);
                }
                portal.executed=true;
                if(norm=="commit"||norm=="rollback")portals.clear();
            }else if(type=='C'){
                auto kind=in.bytes(1);auto name=in.name();in.end();
                if(kind=="S")close_statement(name);
                else{require(kind=="P","invalid Close type");portals.erase(name);}
                msg(fd,'3',"");
            }else throw std::runtime_error("unsupported frontend message; Sync required");
        }catch(const std::exception& e){
            failed=session.in_transaction();extended_error=true;
            error(fd,failed&&std::string_view(e.what()).starts_with("current transaction is aborted")?"25P02":"XX000",e.what());
        }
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
    require(argc>=2&&argc%2==0,"usage: rdb-server DATABASE_DIRECTORY [--port N] [--clients N] [--shards N] [--checkpoint-every N] [--idle-timeout-sec N] [--prepared-plan-cache 0|1]");
    size_t port=55433,max_clients=16,idle_timeout=60;Options options;bool plan_cache=true;
    for(int i=2;i<argc;i+=2){
        std::string k=argv[i];
        if(k=="--port")port=number(argv[i+1],0,65535);
        else if(k=="--clients")max_clients=number(argv[i+1],1,64);
        else if(k=="--shards")options.shards=number(argv[i+1],1,64);
        else if(k=="--checkpoint-every")options.checkpoint_every=number(argv[i+1],0,1000000000);
        else if(k=="--idle-timeout-sec")idle_timeout=number(argv[i+1],1,3600);
        else if(k=="--prepared-plan-cache")plan_cache=number(argv[i+1],0,1)!=0;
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
                c->thread=std::thread([ptr,&engine,plan_cache]{
                    try{serve(ptr->fd,engine,plan_cache);}catch(const std::exception& e){try{error(ptr->fd,"08P01",e.what());}catch(...){}}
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
