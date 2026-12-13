#include "rdb/sql.hpp"
#include <algorithm>
#include <charconv>
#include <cctype>
#include <sstream>
#include <stdexcept>
#include <string_view>
#include <vector>
namespace rdb {
namespace {
void require(bool v,const char* msg){if(!v)throw std::runtime_error(msg);}
bool alpha(char c){return (c>='a'&&c<='z')||(c>='A'&&c<='Z')||c=='_';}
bool digit(char c){return c>='0'&&c<='9';}
struct Parser{
    std::vector<std::string> tokens;std::size_t pos=0;
    explicit Parser(const std::string& s){
        require(s.size()<=65536,"statement too large");
        for(std::size_t i=0;i<s.size();){
            char c=s[i];if(std::isspace(static_cast<unsigned char>(c))){++i;continue;}
            if(alpha(c)){std::string t;while(i<s.size()&&(alpha(s[i])||digit(s[i]))){t+=char(std::tolower(static_cast<unsigned char>(s[i++])));}tokens.push_back(t);}
            else if(digit(c)||c=='-'){auto j=i++;while(i<s.size()&&digit(s[i]))++i;tokens.push_back(s.substr(j,i-j));}
            else if(std::string_view("(),=*;").find(c)!=std::string_view::npos){tokens.emplace_back(1,c);++i;}
            else throw std::runtime_error("unsupported SQL token");
        }
    }
    bool take(std::string_view t){if(pos<tokens.size()&&tokens[pos]==t){++pos;return true;}return false;}
    void expect(std::string_view t){if(!take(t))throw std::runtime_error("expected "+std::string(t));}
    std::string name(){require(pos<tokens.size(),"table name required");auto t=tokens[pos++];require(!t.empty()&&alpha(t[0])&&t.size()<=63,"invalid table name");return t;}
    Value integer(){
        require(pos<tokens.size(),"integer required");const auto& t=tokens[pos++];Value v;
        auto [p,ec]=std::from_chars(t.data(),t.data()+t.size(),v);
        require(ec==std::errc{}&&p==t.data()+t.size(),"invalid BIGINT");return v;
    }
    void end(){take(";");require(pos==tokens.size(),"unexpected trailing SQL");}
};
std::string catalog(const std::string& t){return "c:"+t;}
std::string prefix(const std::string& t){return "r:"+t+":";}
std::string row(const std::string& t,Value id){return prefix(t)+std::to_string(id);}
void exists(Engine::Transaction& tx,const std::string& t){require(tx.read(catalog(t))==1,"table does not exist");}
Value row_id(const std::string& k,const std::string& p){
    Value v;auto [end,ec]=std::from_chars(k.data()+p.size(),k.data()+k.size(),v);
    require(ec==std::errc{}&&end==k.data()+k.size(),"invalid stored row key");return v;
}
std::string statement(Parser& p,Engine::Transaction& tx){
    if(p.take("create")){
        p.expect("table");auto t=p.name();p.expect("(");p.expect("id");p.expect("bigint");p.expect("primary");p.expect("key");p.expect(",");p.expect("value");p.expect("bigint");p.expect(")");p.end();
        require(!tx.read(catalog(t)),"table already exists");tx.write(catalog(t),1);return "CREATE TABLE";
    }
    if(p.take("insert")){
        p.expect("into");auto t=p.name();p.expect("values");p.expect("(");auto id=p.integer();p.expect(",");auto v=p.integer();p.expect(")");p.end();exists(tx,t);
        auto k=row(t,id);require(!tx.read(k),"duplicate primary key");tx.write(k,v);return "INSERT 1";
    }
    if(p.take("update")){
        auto t=p.name();p.expect("set");p.expect("value");p.expect("=");auto v=p.integer();p.expect("where");p.expect("id");p.expect("=");auto id=p.integer();p.end();exists(tx,t);
        auto k=row(t,id);if(!tx.read(k))return "UPDATE 0";tx.write(k,v);return "UPDATE 1";
    }
    if(p.take("delete")){
        p.expect("from");auto t=p.name();p.expect("where");p.expect("id");p.expect("=");auto id=p.integer();p.end();exists(tx,t);
        auto k=row(t,id);if(!tx.read(k))return "DELETE 0";tx.erase(k);return "DELETE 1";
    }
    if(p.take("select")){
        p.expect("*");p.expect("from");auto t=p.name();std::optional<Value> id;
        if(p.take("where")){p.expect("id");p.expect("=");id=p.integer();}
        p.end();exists(tx,t);
        std::vector<std::pair<Value,Value>> result;
        if(id){if(auto v=tx.read(row(t,*id)))result.emplace_back(*id,*v);}
        else{auto pr=prefix(t);for(const auto& [k,v]:tx.scan(pr))result.emplace_back(row_id(k,pr),*v);std::sort(result.begin(),result.end());}
        std::ostringstream o;o<<"id\tvalue\n";for(auto [k,v]:result)o<<k<<'\t'<<v<<'\n';o<<"("<<result.size()<<" rows)";return o.str();
    }
    if(p.take("show")){
        p.expect("tables");p.end();std::ostringstream o;o<<"table\n";auto names=tx.scan("c:");
        for(const auto& [k,v]:names){require(v==1,"invalid catalog");o<<k.substr(2)<<'\n';}o<<"("<<names.size()<<" tables)";return o.str();
    }
    throw std::runtime_error("unsupported SQL statement");
}
}
std::string Session::execute(const std::string& sql){
    Parser p(sql);
    if(p.take("begin")){
        p.end();require(!active,"transaction already active");active.reset(new Engine::Transaction(engine.begin()));return "BEGIN";
    }
    if(p.take("commit")){
        p.end();require(bool(active),"no active transaction");auto c=active->commit();active.reset();require(c.ok,"transaction conflict or capacity limit");return "COMMIT "+std::to_string(c.lsn);
    }
    if(p.take("rollback")){
        p.end();require(bool(active),"no active transaction");active->rollback();active.reset();return "ROLLBACK";
    }
    if(active)return statement(p,*active);
    auto tx=engine.begin();auto result=statement(p,tx);require(tx.commit().ok,"transaction conflict or capacity limit");return result;
}
}
