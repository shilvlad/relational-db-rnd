#include "rdb/sql.hpp"
#include <algorithm>
#include <bit>
#include <limits>
#include <variant>
#include <set>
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
            else if(c=='\''){
                std::string t(1,'\'');++i;bool closed=false;
                while(i<s.size()){char q=s[i++];if(q=='\''){if(i<s.size()&&s[i]=='\''){++i;t+=q;}else{closed=true;break;}}else t+=q;}
                require(closed,"unterminated string");tokens.push_back(std::move(t));
            }
            else if(c=='<'||c=='>'||c=='!'){
                std::string t(1,c);++i;
                if(i<s.size()&&(s[i]=='='||(c=='<'&&s[i]=='>')))t+=s[i++];
                require(t!="!","invalid operator");tokens.push_back(std::move(t));
            }
            else if(std::string_view("(),=*;").find(c)!=std::string_view::npos){tokens.emplace_back(1,c);++i;}
            else throw std::runtime_error("unsupported SQL token");
        }
    }
    bool take(std::string_view t){if(pos<tokens.size()&&tokens[pos]==t){++pos;return true;}return false;}
    void expect(std::string_view t){if(!take(t))throw std::runtime_error("expected "+std::string(t));}
    std::string next(){require(pos<tokens.size(),"unexpected end of SQL");return tokens[pos++];}
    std::string name(){auto t=next();require(!t.empty()&&alpha(t[0])&&t.size()<=63,"invalid identifier");return t;}
    Value integer(){
        auto t=next();Value v=0;auto [p,ec]=std::from_chars(t.data(),t.data()+t.size(),v);
        require(ec==std::errc{}&&p==t.data()+t.size(),"invalid integer");return v;
    }
    void end(){take(";");require(pos==tokens.size(),"unexpected trailing SQL");}
};
enum class Type:unsigned char{bigint=1,integer=2,boolean=3,text=4};
using Field=std::variant<std::monostate,Value,bool,std::string>;
using Row=std::vector<Field>;
struct Column{std::string name;Type type;bool pk=false,notnull=false;std::string index_name={};};
struct Schema{
    std::vector<Column> columns;std::size_t pk=0;
    std::size_t index(const std::string& name)const{
        for(std::size_t i=0;i<columns.size();++i)if(columns[i].name==name)return i;
        throw std::runtime_error("unknown column "+name);
    }
};
constexpr std::size_t max_columns=32;
void append(Blob& b,std::uint64_t n,std::size_t bytes){for(std::size_t i=0;i<bytes;++i)b+=static_cast<char>(n>>(8*i));}
struct Reader{
    const Blob& b;std::size_t off=0;
    std::uint64_t number(std::size_t bytes){require(bytes<=b.size()-off,"truncated typed value");std::uint64_t n=0;for(std::size_t i=0;i<bytes;++i)n|=std::uint64_t(static_cast<unsigned char>(b[off++]))<<(8*i);return n;}
    std::string str(std::size_t n){require(n<=b.size()-off,"truncated typed string");auto s=b.substr(off,n);off+=n;return s;}
    void end(){require(off==b.size(),"trailing typed bytes");}
};
void validate_schema(Schema& s){
    require(!s.columns.empty()&&s.columns.size()<=max_columns,"column limit (1..32)");
    std::set<std::string> names,indexes;unsigned pk=0;
    for(std::size_t i=0;i<s.columns.size();++i){
        auto& c=s.columns[i];require(!c.name.empty()&&c.name.size()<=63&&alpha(c.name[0])&&std::all_of(c.name.begin(),c.name.end(),[](char x){return alpha(x)||digit(x);})&&names.insert(c.name).second,"invalid or duplicate column");
        require(c.type>=Type::bigint&&c.type<=Type::text,"invalid type");
        if(!c.index_name.empty())require(!c.pk&&c.type!=Type::text&&c.index_name.size()<=63&&alpha(c.index_name[0])&&std::all_of(c.index_name.begin(),c.index_name.end(),[](char x){return alpha(x)||digit(x);})&&indexes.insert(c.index_name).second,"invalid index descriptor");
        if(c.pk){require(c.type==Type::bigint||c.type==Type::integer,"PRIMARY KEY must be INTEGER or BIGINT");c.notnull=true;s.pk=i;++pk;}
    }
    require(pk==1,"exactly one PRIMARY KEY required");
}
Blob encode_schema(const Schema& s){
    bool indexed=std::any_of(s.columns.begin(),s.columns.end(),[](const auto& c){return !c.index_name.empty();});
    Blob b;append(b,indexed?2:1,1);append(b,s.columns.size(),1);
    for(const auto& c:s.columns){
        append(b,c.name.size(),1);b+=c.name;append(b,static_cast<unsigned char>(c.type),1);append(b,(c.pk?1:0)|(c.notnull?2:0),1);
        if(indexed){append(b,c.index_name.size(),1);b+=c.index_name;}
    }
    require(b.size()<=max_blob_bytes,"schema too large");return b;
}
Schema decode_schema(const Blob& b){
    Reader r{b};auto version=r.number(1);require(version==1||version==2,"schema format");auto count=r.number(1);require(count>=1&&count<=max_columns,"invalid schema count");
    Schema s;for(std::size_t i=0;i<count;++i){
        auto n=r.number(1);auto name=r.str(n);auto type=static_cast<Type>(r.number(1));auto flags=r.number(1);
        require(flags<=3&&(!(flags&1)||(flags&2)),"schema flags");
        Column c{name,type,bool(flags&1),bool(flags&2)};
        if(version==2)c.index_name=r.str(r.number(1));
        s.columns.push_back(std::move(c));
    }
    r.end();validate_schema(s);return s;
}
void validate_field(const Column& c,const Field& f){
    if(std::holds_alternative<std::monostate>(f)){require(!c.notnull,"NULL violates NOT NULL");return;}
    if(c.type==Type::bigint||c.type==Type::integer){
        require(std::holds_alternative<Value>(f),"integer type mismatch");auto n=std::get<Value>(f);
        if(c.type==Type::integer)require(n>=std::numeric_limits<std::int32_t>::min()&&n<=std::numeric_limits<std::int32_t>::max(),"INTEGER out of range");
    }else if(c.type==Type::boolean)require(std::holds_alternative<bool>(f),"BOOLEAN type mismatch");
    else{require(std::holds_alternative<std::string>(f),"TEXT type mismatch");require(std::get<std::string>(f).size()<=max_blob_bytes,"TEXT too large");}
}
Field literal(Parser& p,const Column& c){
    Field f;
    if(p.take("null"))f=std::monostate{};
    else if(c.type==Type::bigint||c.type==Type::integer)f=p.integer();
    else if(c.type==Type::boolean){if(p.take("true"))f=true;else{p.expect("false");f=false;}}
    else{auto t=p.next();require(!t.empty()&&t[0]=='\'',"TEXT literal required");f=t.substr(1);}
    validate_field(c,f);return f;
}
Blob encode_row(const Schema& s,const Row& row){
    require(row.size()==s.columns.size(),"row width");Blob b;append(b,1,1);
    for(std::size_t i=0;i<row.size();++i){
        const auto& f=row[i];validate_field(s.columns[i],f);
        if(std::holds_alternative<std::monostate>(f)){append(b,0,1);continue;}
        append(b,1,1);
        if(auto v=std::get_if<Value>(&f))append(b,std::bit_cast<std::uint64_t>(*v),8);
        else if(auto v=std::get_if<bool>(&f))append(b,*v,1);
        else{const auto& str=std::get<std::string>(f);append(b,str.size(),2);b+=str;}
    }
    require(b.size()<=max_blob_bytes,"encoded row exceeds 4096 bytes");return b;
}
Row decode_row(const Schema& s,const Blob& b){
    Reader r{b};require(r.number(1)==1,"row format");Row row;
    for(const auto& c:s.columns){
        auto present=r.number(1);require(present<=1,"row flag");Field f;
        if(present){
            if(c.type==Type::bigint||c.type==Type::integer)f=std::bit_cast<Value>(r.number(8));
            else if(c.type==Type::boolean){auto v=r.number(1);require(v<=1,"BOOLEAN encoding");f=bool(v);}
            else f=r.str(r.number(2));
        }
        validate_field(c,f);row.push_back(std::move(f));
    }
    r.end();return row;
}
std::string show(const Field& f){
    if(auto v=std::get_if<Value>(&f))return std::to_string(*v);
    if(auto v=std::get_if<bool>(&f))return *v?"true":"false";
    if(auto v=std::get_if<std::string>(&f)){
        std::string out="'";for(char c:*v){if(c=='\'')out+="''";else if(c=='\t')out+="\\t";else if(c=='\n')out+="\\n";else if(c=='\r')out+="\\r";else if(c=='\\')out+="\\\\";else if(static_cast<unsigned char>(c)<32||c==127){constexpr char hex[]="0123456789abcdef";out+="\\x";out+=hex[static_cast<unsigned char>(c)>>4];out+=hex[static_cast<unsigned char>(c)&15];}else out+=c;}return out+"'";
    }
    return "NULL";
}
std::string catalog(const std::string& t){return "c:"+t;}
std::string prefix(const std::string& t){return "r:"+t+":";}
std::string key(const std::string& t,Value id){return prefix(t)+std::to_string(id);}
Schema schema(Engine::Transaction& tx,const std::string& t){auto b=tx.read_blob(catalog(t));require(b.has_value(),"table does not exist");return decode_schema(*b);}
Row stored_row(const Schema& s,const std::string& t,const std::string& k,const Blob& b){auto row=decode_row(s,b);require(key(t,std::get<Value>(row[s.pk]))==k,"stored primary key mismatch");return row;}
struct Predicate{std::size_t col;std::string op;Field value;};
using Predicates=std::vector<Predicate>;
Predicates predicates(Parser& p,const Schema& s){
    Predicates out;
    if(!p.take("where"))return out;
    do{
        auto col=s.index(p.name());auto c=s.columns[col];c.notnull=false;
        if(p.take("is")){bool neg=p.take("not");p.expect("null");out.push_back({col,neg?"is not null":"is null",{}});}
        else{
            auto op=p.next();require(op=="="||op=="<"||op==">"||op=="<="||op==">="||op=="<>"||op=="!=","unsupported comparison");
            out.push_back({col,op,literal(p,c)});
        }
    }while(p.take("and"));
    return out;
}
bool is_null(const Field& f){return std::holds_alternative<std::monostate>(f);}
bool matches(const Row& row,const Predicates& filters){
    for(const auto& f:filters){
        const auto& v=row[f.col];
        if(f.op=="is null"){if(!is_null(v))return false;continue;}
        if(f.op=="is not null"){if(is_null(v))return false;continue;}
        if(is_null(v)||is_null(f.value))return false;
        bool ok=f.op=="="?v==f.value:f.op=="<"?v<f.value:f.op==">"?v>f.value:f.op=="<="?v<=f.value:f.op==">="?v>=f.value:v!=f.value;
        if(!ok)return false;
    }
    return true;
}
std::string token(const Field& f){
    if(is_null(f))return "n";
    if(auto v=std::get_if<Value>(&f))return "i"+std::to_string(*v);
    if(auto v=std::get_if<bool>(&f))return *v?"b1":"b0";
    throw std::runtime_error("TEXT indexes not supported");
}
std::string idx_prefix(const Column& c,const Field& f){return "x:"+c.index_name+":"+token(f)+":";}
std::string idx_key(const Column& c,const Field& f,Value pk){return idx_prefix(c,f)+std::to_string(pk);}
void index_changes(BlobWrites& changes,const Schema& s,const Row* old,const Row* next){
    for(std::size_t i=0;i<s.columns.size();++i){
        const auto& c=s.columns[i];if(c.index_name.empty())continue;
        if(old&&next&&(*old)[i]==(*next)[i])continue;
        if(old)changes[idx_key(c,(*old)[i],std::get<Value>((*old)[s.pk]))]=std::nullopt;
        if(next)changes[idx_key(c,(*next)[i],std::get<Value>((*next)[s.pk]))]=Blob{};
    }
}
enum class Access{full,primary,secondary,empty};
struct Plan{Access access=Access::full;std::size_t filter=0;};
Plan plan(const Schema& s,const Predicates& filters){
    for(std::size_t i=0;i<filters.size();++i){
        const auto& f=filters[i];
        if((f.op!="is null"&&f.op!="is not null"&&is_null(f.value))||(f.op=="is null"&&s.columns[f.col].notnull))return {Access::empty,i};
    }
    for(std::size_t i=0;i<filters.size();++i)if(filters[i].col==s.pk&&filters[i].op=="=")return {Access::primary,i};
    for(std::size_t i=0;i<filters.size();++i){const auto& f=filters[i];if(!s.columns[f.col].index_name.empty()&&(f.op=="="||f.op=="is null"))return {Access::secondary,i};}
    return {};
}
std::string explain(const Schema& s,const Predicates& filters,Plan p){
    if(p.access==Access::empty)return "Empty Result";
    if(p.access==Access::primary)return "Primary Key Lookup";
    if(p.access==Access::secondary)return "Index Scan using "+s.columns[filters[p.filter].col].index_name;
    return "Full Scan";
}
std::map<Value,Row> select_rows(Engine::Transaction& tx,const std::string& t,const Schema& s,const Predicates& filters,Plan p){
    std::map<Value,Row> rows;
    auto visit=[&](const std::string& k,const Blob& b){
        auto row=stored_row(s,t,k,b);auto pk=std::get<Value>(row[s.pk]);if(matches(row,filters))rows.emplace(pk,std::move(row));
    };
    if(p.access==Access::primary){
        auto k=key(t,std::get<Value>(filters[p.filter].value));if(auto b=tx.read_blob(k))visit(k,*b);
    }else if(p.access==Access::secondary){
        const auto& f=filters[p.filter];auto pr=idx_prefix(s.columns[f.col],f.value);
        for(const auto& [ik,v]:tx.scan_blob(pr)){
            require(v&&v->empty(),"invalid index value");Value id=0;
            auto [end,ec]=std::from_chars(ik.data()+pr.size(),ik.data()+ik.size(),id);
            require(ec==std::errc{}&&end==ik.data()+ik.size(),"invalid index key");
            auto k=key(t,id);auto b=tx.read_blob(k);require(b.has_value(),"dangling index entry");
            auto row=stored_row(s,t,k,*b);require(row[f.col]==f.value,"stale index entry");
            if(matches(row,filters))rows.emplace(id,std::move(row));
        }
    }else if(p.access==Access::full){
        for(const auto& [k,b]:tx.scan_blob(prefix(t)))visit(k,*b);
    }
    return rows;
}
std::string statement(Parser& p,Engine::Transaction& tx){
    if(p.take("create")&&p.take("index")){
        auto name=p.name();p.expect("on");auto t=p.name();auto s=schema(tx,t);
        p.expect("(");auto i=s.index(p.name());p.expect(")");p.end();
        auto& c=s.columns[i];require(!c.pk&&c.type!=Type::text&&c.index_name.empty(),"index requires unindexed non-PK INTEGER, BIGINT or BOOLEAN column");
        require(!tx.read_blob("n:"+name),"index name already exists");
        c.index_name=name;
        BlobWrites changes;changes[catalog(t)]=encode_schema(s);changes["n:"+name]=t;
        tx.watch_prefix(prefix(t)); // Reject phantoms and row changes since the DDL snapshot.
        for(const auto& [k,b]:tx.scan_blob(prefix(t))){
            auto row=stored_row(s,t,k,*b);changes[idx_key(c,row[i],std::get<Value>(row[s.pk]))]=Blob{};
        }
        tx.apply_blob(std::move(changes));return "CREATE INDEX";
    }
    // The failed CREATE INDEX lookahead may have consumed CREATE.
    if(p.pos==1&&p.tokens[0]=="create")--p.pos;
    if(p.take("create")){
        p.expect("table");auto t=p.name();p.expect("(");Schema s;
        do{
            Column c;c.name=p.name();
            if(p.take("bigint"))c.type=Type::bigint;else if(p.take("integer"))c.type=Type::integer;else if(p.take("boolean"))c.type=Type::boolean;else{p.expect("text");c.type=Type::text;}
            if(p.take("primary")){p.expect("key");c.pk=true;}
            if(p.take("not")){p.expect("null");c.notnull=true;}
            s.columns.push_back(std::move(c));require(s.columns.size()<=max_columns,"column limit");
        }while(p.take(","));
        p.expect(")");p.end();validate_schema(s);require(!tx.read_blob(catalog(t)),"table already exists");tx.write_blob(catalog(t),encode_schema(s));return "CREATE TABLE";
    }
    if(p.take("insert")){
        p.expect("into");auto t=p.name();auto s=schema(tx,t);std::vector<std::size_t> cols;
        if(p.take("(")){do{auto i=s.index(p.name());require(std::find(cols.begin(),cols.end(),i)==cols.end(),"duplicate insert column");cols.push_back(i);}while(p.take(","));p.expect(")");}
        else for(std::size_t i=0;i<s.columns.size();++i)cols.push_back(i);
        p.expect("values");p.expect("(");Row row(s.columns.size());
        for(std::size_t j=0;j<cols.size();++j){if(j)p.expect(",");row[cols[j]]=literal(p,s.columns[cols[j]]);}
        p.expect(")");p.end();auto b=encode_row(s,row);auto k=key(t,std::get<Value>(row[s.pk]));require(!tx.read_blob(k),"duplicate primary key");
        tx.watch_key(catalog(t));BlobWrites changes;changes[k]=std::move(b);index_changes(changes,s,nullptr,&row);tx.apply_blob(std::move(changes));return "INSERT 1";
    }
    if(p.take("update")){
        auto t=p.name();auto s=schema(tx,t);p.expect("set");std::map<std::size_t,Field> updates;
        do{auto i=s.index(p.name());require(i!=s.pk,"cannot update primary key");p.expect("=");auto v=literal(p,s.columns[i]);require(updates.emplace(i,std::move(v)).second,"duplicate assignment");}while(p.take(","));
        auto filters=predicates(p,s);require(!filters.empty(),"UPDATE requires WHERE");p.end();
        auto rows=select_rows(tx,t,s,filters,plan(s,filters));BlobWrites changes;
        for(const auto& [pk,old]:rows){auto next=old;for(const auto& [i,v]:updates)next[i]=v;changes[key(t,pk)]=encode_row(s,next);index_changes(changes,s,&old,&next);}
        tx.watch_key(catalog(t));tx.apply_blob(std::move(changes));return "UPDATE "+std::to_string(rows.size());
    }
    if(p.take("delete")){
        p.expect("from");auto t=p.name();auto s=schema(tx,t);auto filters=predicates(p,s);require(!filters.empty(),"DELETE requires WHERE");p.end();
        auto rows=select_rows(tx,t,s,filters,plan(s,filters));BlobWrites changes;
        for(const auto& [pk,row]:rows){changes[key(t,pk)]=std::nullopt;index_changes(changes,s,&row,nullptr);}
        tx.watch_key(catalog(t));tx.apply_blob(std::move(changes));return "DELETE "+std::to_string(rows.size());
    }
    bool explaining=p.take("explain");
    if(p.take("select")){
        bool all=p.take("*");std::vector<std::string> names;if(!all){do{names.push_back(p.name());}while(p.take(","));}
        p.expect("from");auto t=p.name();auto s=schema(tx,t);std::vector<std::size_t> cols;
        if(all){for(std::size_t i=0;i<s.columns.size();++i)cols.push_back(i);}else for(const auto& n:names)cols.push_back(s.index(n));
        auto filters=predicates(p,s);p.end();auto chosen=plan(s,filters);
        if(explaining)return explain(s,filters,chosen);
        auto rows=select_rows(tx,t,s,filters,chosen);
        std::ostringstream o;for(std::size_t i=0;i<cols.size();++i){if(i)o<<'\t';o<<s.columns[cols[i]].name;}o<<'\n';
        for(const auto& [pk,row]:rows){(void)pk;for(std::size_t i=0;i<cols.size();++i){if(i)o<<'\t';o<<show(row[cols[i]]);}o<<'\n';}o<<"("<<rows.size()<<" rows)";return o.str();
    }
    require(!explaining,"EXPLAIN supports SELECT only");
    if(p.take("show")){
        if(p.take("indexes")){p.expect("from");auto t=p.name();p.end();auto s=schema(tx,t);std::ostringstream o;o<<"index\tcolumn\n";for(const auto& c:s.columns)if(!c.index_name.empty())o<<c.index_name<<'\t'<<c.name<<'\n';return o.str();}
        p.expect("tables");p.end();std::ostringstream o;o<<"table\n";auto names=tx.scan_blob("c:");
        for(const auto& [k,v]:names){(void)decode_schema(*v);o<<k.substr(2)<<'\n';}o<<"("<<names.size()<<" tables)";return o.str();
    }
    if(p.take("describe")){
        auto t=p.name();p.end();auto s=schema(tx,t);std::ostringstream o;o<<"column\ttype\tnot_null\tprimary_key\n";
        for(const auto& c:s.columns){const char* type=c.type==Type::bigint?"BIGINT":c.type==Type::integer?"INTEGER":c.type==Type::boolean?"BOOLEAN":"TEXT";o<<c.name<<'\t'<<type<<'\t'<<(c.notnull?"true":"false")<<'\t'<<(c.pk?"true":"false")<<'\n';}o<<"("<<s.columns.size()<<" columns)";return o.str();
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
