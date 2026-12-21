#include "rdb/sql.hpp"
#include <algorithm>
#include <unordered_map>
#include <type_traits>
#include <chrono>
#include <bit>
#include <bitset>
#include <limits>
#include <variant>
#include <set>
#include <span>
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
constexpr std::size_t max_parameters=256;
bool numeric_oid(std::uint32_t oid){return oid==20||oid==23;}
bool text_oid(std::uint32_t oid){return oid==25||oid==1043;}
bool supported_oid(std::uint32_t oid){return numeric_oid(oid)||text_oid(oid)||oid==16;}
Value parse_integer(const std::string& t){
    Value v=0;auto [p,ec]=std::from_chars(t.data(),t.data()+t.size(),v);
    require(ec==std::errc{}&&p==t.data()+t.size(),"invalid integer");return v;
}
const std::optional<std::string>& parameter_value(const WirePreparation& prep,const WireValues& values,std::size_t index){
    require(index<values.size()&&index<prep.parameter_types.size(),"missing parameter value");
    const auto& value=values[index];
    if(value&&prep.parameter_types[index]==23){auto n=parse_integer(*value);require(n>=INT32_MIN&&n<=INT32_MAX,"INTEGER parameter out of range");}
    return value;
}
struct Parser{
    std::vector<std::string> owned;std::span<const std::string> tokens;std::size_t pos=0;
    WirePreparation* prepared;const WireValues* values;
    std::bitset<max_parameters> used;
    explicit Parser(const std::string& s,WirePreparation* prep=nullptr,const WireValues* bound=nullptr):prepared(prep),values(bound){
        if(prepared&&values){tokens=prepared->tokens;return;}
        require(s.size()<=(prepared?16384U:65536U),"statement too large");
        for(std::size_t i=0;i<s.size();){
            char c=s[i];if(std::isspace(static_cast<unsigned char>(c))){++i;continue;}
            if(alpha(c)){std::string t;while(i<s.size()&&(alpha(s[i])||digit(s[i]))){t+=char(std::tolower(static_cast<unsigned char>(s[i++])));}owned.push_back(t);}
            else if(c=='$'&&prepared){
                auto j=i++;require(i<s.size()&&digit(s[i])&&s[i]!='0',"invalid parameter number");
                while(i<s.size()&&digit(s[i]))++i;
                owned.push_back(s.substr(j,i-j));
            }
            else if(digit(c)||c=='-'){auto j=i++;while(i<s.size()&&digit(s[i]))++i;owned.push_back(s.substr(j,i-j));}
            else if(c=='\''){
                std::string t(1,'\'');++i;bool closed=false;
                while(i<s.size()){char q=s[i++];if(q=='\''){if(i<s.size()&&s[i]=='\''){++i;t+=q;}else{closed=true;break;}}else t+=q;}
                require(closed,"unterminated string");owned.push_back(std::move(t));
            }
            else if(c=='<'||c=='>'||c=='!'){
                std::string t(1,c);++i;
                if(i<s.size()&&(s[i]=='='||(c=='<'&&s[i]=='>')))t+=s[i++];
                require(t!="!","invalid operator");owned.push_back(std::move(t));
            }
            else if(std::string_view("(),=*;.").find(c)!=std::string_view::npos){owned.emplace_back(1,c);++i;}
            else throw std::runtime_error("unsupported SQL token");
        }
        if(prepared){require(owned.size()<=4096,"prepared token limit");prepared->tokens=std::move(owned);tokens=prepared->tokens;}else tokens=owned;
    }
    bool take(std::string_view t){if(pos<tokens.size()&&tokens[pos]==t){++pos;return true;}return false;}
    void expect(std::string_view t){if(!take(t))throw std::runtime_error("expected "+std::string(t));}
    std::string next(){require(pos<tokens.size(),"unexpected end of SQL");return tokens[pos++];}
    std::string name(){auto t=next();require(!t.empty()&&alpha(t[0])&&t.size()<=63,"invalid identifier");return t;}
    std::string reference(){auto n=name();if(take("."))n+="."+name();return n;}
    bool describing()const{return prepared&&!values;}
    bool has_parameter()const{return prepared&&pos<tokens.size()&&tokens[pos].starts_with("$");}
    std::optional<std::string> parameter(std::uint32_t expected){
        auto t=next();auto id=parse_integer(t.substr(1));
        require(id>0&&id<=static_cast<Value>(max_parameters),"parameter number limit");
        auto index=static_cast<std::size_t>(id-1);
        auto& types=prepared->parameter_types;
        if(describing()){
            if(types.size()<=index)types.resize(index+1);
            if(!types[index])types[index]=expected;
        }
        require(index<types.size(),"missing parameter type");auto oid=types[index];
        require(supported_oid(oid)&&(oid==expected||(numeric_oid(oid)&&numeric_oid(expected))||(text_oid(oid)&&text_oid(expected))),"parameter type mismatch");
        used.set(index);
        if(describing())return expected==16?"false":numeric_oid(expected)?"0":"";
        require(values,"missing parameter value");return parameter_value(*prepared,*values,index);
    }
    Value integer(){
        if(has_parameter()){auto v=parameter(20);require(v.has_value(),"NULL LIMIT/OFFSET unsupported");return parse_integer(*v);}
        return parse_integer(next());
    }
    void end(){
        take(";");require(pos==tokens.size(),"unexpected trailing SQL");
        if(prepared)require(used.count()==prepared->parameter_types.size(),"unused or missing parameter number");
    }
};
enum class Type:unsigned char{bigint=1,integer=2,boolean=3,text=4};
using Field=std::variant<std::monostate,Value,bool,std::string>;
using Row=std::vector<Field>;
struct Column{std::string name;Type type;bool pk=false,notnull=false;std::string index_name={};};
struct OrderedIndex{std::string name;std::vector<std::size_t> cols;};
struct Schema{
    std::vector<Column> columns;std::size_t pk=0;
    std::vector<OrderedIndex> ordered;
    std::size_t index(const std::string& name)const{
        for(std::size_t i=0;i<columns.size();++i)if(columns[i].name==name)return i;
        std::optional<std::size_t> found;
        if(name.find('.')==std::string::npos)for(std::size_t i=0;i<columns.size();++i){
            auto pos=columns[i].name.find('.');
            if(pos!=std::string::npos&&columns[i].name.substr(pos+1)==name){
                require(!found,"ambiguous column");found=i;
            }
        }
        if(found)return *found;
        throw std::runtime_error("unknown column "+name);
    }
};
constexpr std::size_t no_parameter=max_parameters;
struct Operand{Field constant;std::size_t parameter=no_parameter;};
}
struct PreparedPlan{
    enum class Kind{select,insert,update,erase};
    Kind kind;
    std::string table,catalog_key;
    Blob descriptor;
    Schema schema;
    Operand point;
    std::vector<std::size_t> columns;
    std::vector<std::pair<std::size_t,Operand>> assignments;
    std::vector<std::vector<Operand>> insert_rows;
    PreparedPlan(Kind k,std::string t,Blob b,Schema s):kind(k),table(std::move(t)),catalog_key("c:"+table),descriptor(std::move(b)),schema(std::move(s)){}
};
namespace {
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
    require(s.ordered.size()<=16,"ordered index count limit");
    for(const auto& idx:s.ordered){
        require(!idx.name.empty()&&idx.name.size()<=63&&alpha(idx.name[0])&&std::all_of(idx.name.begin(),idx.name.end(),[](char x){return alpha(x)||digit(x);})&&indexes.insert(idx.name).second,"invalid ordered index name");
        require(!idx.cols.empty()&&idx.cols.size()<=4,"ordered index width");
        std::set<std::size_t> seen;
        for(auto c:idx.cols)require(c<s.columns.size()&&c!=s.pk&&s.columns[c].type!=Type::text&&seen.insert(c).second,"invalid ordered index column");
    }
}
Blob encode_schema(const Schema& s){
    bool indexed=std::any_of(s.columns.begin(),s.columns.end(),[](const auto& c){return !c.index_name.empty();});
    Blob b;append(b,!s.ordered.empty()?3:indexed?2:1,1);append(b,s.columns.size(),1);
    for(const auto& c:s.columns){
        append(b,c.name.size(),1);b+=c.name;append(b,static_cast<unsigned char>(c.type),1);append(b,(c.pk?1:0)|(c.notnull?2:0),1);
        if(indexed||!s.ordered.empty()){append(b,c.index_name.size(),1);b+=c.index_name;}
    }
    if(!s.ordered.empty()){
        append(b,s.ordered.size(),1);
        for(const auto& idx:s.ordered){append(b,idx.name.size(),1);b+=idx.name;append(b,idx.cols.size(),1);for(auto c:idx.cols)append(b,c,1);}
    }
    require(b.size()<=max_blob_bytes,"schema too large");return b;
}
Schema decode_schema(const Blob& b){
    Reader r{b};auto version=r.number(1);require(version==1||version==2||version==3,"schema format");auto count=r.number(1);require(count>=1&&count<=max_columns,"invalid schema count");
    Schema s;for(std::size_t i=0;i<count;++i){
        auto n=r.number(1);auto name=r.str(n);auto type=static_cast<Type>(r.number(1));auto flags=r.number(1);
        require(flags<=3&&(!(flags&1)||(flags&2)),"schema flags");
        Column c{name,type,bool(flags&1),bool(flags&2)};
        if(version>=2)c.index_name=r.str(r.number(1));
        s.columns.push_back(std::move(c));
    }
    if(version==3){
        auto n=r.number(1);require(n>=1&&n<=16,"ordered index count");
        for(std::size_t i=0;i<n;++i){OrderedIndex idx;idx.name=r.str(r.number(1));auto width=r.number(1);require(width>=1&&width<=4,"ordered index width");for(std::size_t j=0;j<width;++j)idx.cols.push_back(r.number(1));s.ordered.push_back(std::move(idx));}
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
Field bound_field(const std::optional<std::string>& v,const Column& c){
    Field f;
    if(!v)f=std::monostate{};
    else if(c.type==Type::bigint||c.type==Type::integer)f=parse_integer(*v);
    else if(c.type==Type::boolean){
        if(*v=="t"||*v=="true"||*v=="1")f=true;
        else{require(*v=="f"||*v=="false"||*v=="0","invalid BOOLEAN parameter");f=false;}
    }else{require(v->find('\0')==std::string::npos,"NUL in TEXT parameter");f=*v;}
    validate_field(c,f);return f;
}
Field literal(Parser& p,const Column& c,Operand* capture=nullptr){
    Field f;
    if(p.has_parameter()){
        auto token=p.pos;
        auto oid=c.type==Type::bigint?20U:c.type==Type::integer?23U:c.type==Type::boolean?16U:25U;
        auto value=p.parameter(oid);
        if(capture)capture->parameter=static_cast<std::size_t>(parse_integer(p.tokens[token].substr(1))-1);
        return bound_field(value,c);
    }
    if(p.take("null"))f=std::monostate{};
    else if(c.type==Type::bigint||c.type==Type::integer)f=p.integer();
    else if(c.type==Type::boolean){if(p.take("true"))f=true;else{p.expect("false");f=false;}}
    else{auto t=p.next();require(!t.empty()&&t[0]=='\'',"TEXT literal required");f=t.substr(1);}
    validate_field(c,f);if(capture)capture->constant=f;return f;
}
Field resolve(const Operand& o,const Column& c,const WirePreparation& prep,const WireValues& values){
    if(o.parameter==no_parameter)return o.constant;
    return bound_field(parameter_value(prep,values,o.parameter),c);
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
Schema schema(Engine::Transaction& tx,const std::string& t,Blob* descriptor=nullptr){auto b=tx.read_blob(catalog(t));require(b.has_value(),"table does not exist");auto s=decode_schema(*b);if(descriptor)*descriptor=std::move(*b);return s;}
Row stored_row(const Schema& s,const std::string& t,const std::string& k,const Blob& b){auto row=decode_row(s,b);require(key(t,std::get<Value>(row[s.pk]))==k,"stored primary key mismatch");return row;}
struct Predicate{std::size_t col;std::string op;Field value;};
using Predicates=std::vector<Predicate>;
Predicates predicates(Parser& p,const Schema& s,std::vector<Operand>* operands=nullptr){
    Predicates out;
    if(!p.take("where"))return out;
    do{
        auto col=s.index(p.reference());auto c=s.columns[col];c.notnull=false;
        if(p.take("is")){bool neg=p.take("not");p.expect("null");out.push_back({col,neg?"is not null":"is null",{}});}
        else{
            auto op=p.next();require(op=="="||op=="<"||op==">"||op=="<="||op==">="||op=="<>"||op=="!=","unsupported comparison");
            out.push_back({col,op,literal(p,c,operands?&operands->emplace_back():nullptr)});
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
// Unsigned bytewise order equals signed numeric order after sign-bit flip.
std::string ordered_int(Value v){
    auto bits=std::bit_cast<std::uint64_t>(v)^(std::uint64_t(1)<<63);
    std::string out;for(int i=7;i>=0;--i)out+=static_cast<char>(bits>>(i*8));return out;
}
Value decode_int(std::string_view b){
    require(b.size()==8,"invalid ordered integer");std::uint64_t bits=0;for(unsigned char c:b)bits=(bits<<8)|c;return std::bit_cast<Value>(bits^(std::uint64_t(1)<<63));
}
std::string ordered_field(const Field& f){
    if(is_null(f))return std::string(1,'\1')+std::string(8,'\0');
    Value v=std::holds_alternative<bool>(f)?Value(std::get<bool>(f)):std::get<Value>(f);
    return std::string(1,'\0')+ordered_int(v);
}
std::string successor(std::string s){
    while(!s.empty()&&static_cast<unsigned char>(s.back())==255)s.pop_back();
    require(!s.empty(),"no prefix successor");s.back()=static_cast<char>(static_cast<unsigned char>(s.back())+1);return s;
}
std::string ordered_prefix(const OrderedIndex& idx){return "y:"+idx.name+":";}
std::string ordered_key(const OrderedIndex& idx,const Schema& s,const Row& row){
    auto k=ordered_prefix(idx);for(auto c:idx.cols)k+=ordered_field(row[c]);return k+ordered_int(std::get<Value>(row[s.pk]));
}
void index_changes(BlobWrites& changes,const Schema& s,const Row* old,const Row* next){
    for(std::size_t i=0;i<s.columns.size();++i){
        const auto& c=s.columns[i];if(c.index_name.empty())continue;
        if(old&&next&&(*old)[i]==(*next)[i])continue;
        if(old)changes[idx_key(c,(*old)[i],std::get<Value>((*old)[s.pk]))]=std::nullopt;
        if(next)changes[idx_key(c,(*next)[i],std::get<Value>((*next)[s.pk]))]=Blob{};
    }
    for(const auto& idx:s.ordered){
        auto a=old?ordered_key(idx,s,*old):std::string{},b=next?ordered_key(idx,s,*next):std::string{};
        if(a==b)continue;
        if(old)changes[a]=std::nullopt;
        if(next)changes[b]=Blob{};
    }
}
enum class Access{full,primary,secondary,empty,ordered};
struct Plan{
    Access access=Access::full;std::size_t filter=0;
    std::size_t index=0,equalities=0,score=0;
    std::string lower={},upper={};
    bool range=false;
};
Plan bounds(const Schema& s,const Predicates& filters,std::size_t i){
    const auto& idx=s.ordered[i];Plan p;p.access=Access::ordered;p.index=i;
    auto pr=ordered_prefix(idx);
    for(auto c:idx.cols){
        auto eq=std::find_if(filters.begin(),filters.end(),[&](const auto& f){return f.col==c&&(f.op=="="||f.op=="is null");});
        if(eq!=filters.end()){pr+=ordered_field(eq->value);++p.equalities;p.score+=2;continue;}
        p.lower=pr;p.upper=successor(pr);
        for(const auto& f:filters)if(f.col==c&&(f.op=="<"||f.op=="<="||f.op==">"||f.op==">="||f.op=="is not null")){
            if(!p.range){p.range=true;++p.score;}
            p.upper=std::min(p.upper,pr+std::string(1,'\1'));
            if(f.op=="is not null")continue;
            auto edge=pr+ordered_field(f.value);
            if(f.op==">")p.lower=std::max(p.lower,successor(edge));
            if(f.op==">=")p.lower=std::max(p.lower,edge);
            if(f.op=="<")p.upper=std::min(p.upper,edge);
            if(f.op=="<=")p.upper=std::min(p.upper,successor(edge));
        }
        return p;
    }
    p.lower=pr;p.upper=successor(pr);return p;
}
Plan plan(const Schema& s,const Predicates& filters){
    for(std::size_t i=0;i<filters.size();++i){
        const auto& f=filters[i];
        if((f.op!="is null"&&f.op!="is not null"&&is_null(f.value))||(f.op=="is null"&&s.columns[f.col].notnull))return {Access::empty,i};
    }
    for(std::size_t i=0;i<filters.size();++i)if(filters[i].col==s.pk&&filters[i].op=="=")return {Access::primary,i};
    Plan best;
    for(std::size_t i=0;i<s.ordered.size();++i){auto candidate=bounds(s,filters,i);if(candidate.score>best.score)best=std::move(candidate);}
    if(best.score)return best;
    for(std::size_t i=0;i<filters.size();++i){const auto& f=filters[i];if(!s.columns[f.col].index_name.empty()&&(f.op=="="||f.op=="is null"))return {Access::secondary,i};}
    return {};
}
std::string explain(const Schema& s,const Predicates& filters,Plan p){
    if(p.access==Access::empty)return "Empty Result";
    if(p.access==Access::primary)return "Primary Key Lookup";
    if(p.access==Access::secondary)return "Index Scan using "+s.columns[filters[p.filter].col].index_name;
    if(p.access==Access::ordered)return std::string(p.range?"Index Range Scan using ":"Index Scan using ")+s.ordered[p.index].name;
    return "Full Scan";
}
struct ScanStats{std::size_t visited=0,index_entries=0;};
std::vector<std::pair<Value,Row>> ordered_rows(Engine::Transaction& tx,const std::string& t,const Schema& s,const Predicates& filters,const Plan& p,bool reverse,std::size_t limit,ScanStats* stats){
    std::vector<std::pair<Value,Row>> out;
    auto lower=p.lower,upper=p.upper;const auto& idx=s.ordered[p.index];
    while(lower<upper&&out.size()<limit){
        auto page=tx.range_blob(lower,upper,reverse,std::min<std::size_t>(64,limit-out.size()));
        if(page.empty())break;
        for(const auto& [ik,v]:page){
            if(stats){++stats->visited;++stats->index_entries;}
            require(v.empty()&&ik.size()==ordered_prefix(idx).size()+idx.cols.size()*9+8,"invalid ordered index entry");
            auto id=decode_int(std::string_view(ik).substr(ik.size()-8));auto k=key(t,id);auto b=tx.read_blob(k);
            require(b.has_value(),"dangling ordered index entry");auto row=stored_row(s,t,k,*b);
            require(ordered_key(idx,s,row)==ik,"stale ordered index entry");
            if(matches(row,filters))out.emplace_back(id,std::move(row));
        }
        if(reverse)upper=page.back().first;else lower=page.back().first+std::string(1,'\0');
    }
    return out;
}
std::map<Value,Row> select_rows(Engine::Transaction& tx,const std::string& t,const Schema& s,const Predicates& filters,Plan p,ScanStats* stats=nullptr){
    std::map<Value,Row> rows;
    auto visit=[&](const std::string& k,const Blob& b){
        if(stats)++stats->visited;
        auto row=stored_row(s,t,k,b);auto pk=std::get<Value>(row[s.pk]);if(matches(row,filters))rows.emplace(pk,std::move(row));
    };
    if(p.access==Access::primary){
        auto k=key(t,std::get<Value>(filters[p.filter].value));if(auto b=tx.read_blob(k))visit(k,*b);
    }else if(p.access==Access::secondary){
        const auto& f=filters[p.filter];auto pr=idx_prefix(s.columns[f.col],f.value);
        for(const auto& [ik,v]:tx.scan_blob(pr)){
            if(stats){++stats->index_entries;++stats->visited;}
            require(v&&v->empty(),"invalid index value");Value id=0;
            auto [end,ec]=std::from_chars(ik.data()+pr.size(),ik.data()+ik.size(),id);
            require(ec==std::errc{}&&end==ik.data()+ik.size(),"invalid index key");
            auto k=key(t,id);auto b=tx.read_blob(k);require(b.has_value(),"dangling index entry");
            auto row=stored_row(s,t,k,*b);require(row[f.col]==f.value,"stale index entry");
            if(matches(row,filters))rows.emplace(id,std::move(row));
        }
    }else if(p.access==Access::ordered){
        for(auto& [id,row]:ordered_rows(tx,t,s,filters,p,false,std::numeric_limits<std::size_t>::max(),stats))rows.emplace(id,std::move(row));
    }else if(p.access==Access::full){
        tx.visit_prefix(prefix(t),visit);
    }
    return rows;
}
enum class Agg{none,count,sum,avg,min,max};
struct Projection{Agg agg;std::size_t col;bool star;std::string label;};
constexpr std::size_t no_col=std::numeric_limits<std::size_t>::max();
struct RawProjection{Agg agg=Agg::none;std::string col;bool star=false;std::string alias;};
Agg aggregate(const std::string& n){
    if(n=="count")return Agg::count;
    if(n=="sum")return Agg::sum;
    if(n=="avg")return Agg::avg;
    if(n=="min")return Agg::min;
    if(n=="max")return Agg::max;
    return Agg::none;
}
std::string agg_name(Agg a){
    switch(a){case Agg::count:return "count";case Agg::sum:return "sum";case Agg::avg:return "avg";case Agg::min:return "min";case Agg::max:return "max";default:return "";}
}
using Wide=__int128_t;
std::string wide_text(Wide n){
    if(n==0)return "0";
    bool neg=n<0;if(neg)n=-n;std::string out;
    while(n){out+=char('0'+n%10);n/=10;}
    if(neg)out+='-';
    std::reverse(out.begin(),out.end());return out;
}
// Exact sum and rational AVG ordering: at most 65536 signed int64 inputs, including joins,
// so sums and cross-products fit in signed 128-bit arithmetic.
struct Acc{
    std::uint64_t count=0;Wide sum=0;Field extreme;
    void add(const Projection& p,const Row& row){
        if(p.agg==Agg::none)return;
        if(p.star){++count;return;}
        const auto& v=row[p.col];if(is_null(v))return;
        ++count;
        if(p.agg==Agg::sum||p.agg==Agg::avg)sum+=std::get<Value>(v);
        if(p.agg==Agg::min||p.agg==Agg::max){
            if(is_null(extreme)||(p.agg==Agg::min?v<extreme:v>extreme))extreme=v;
        }
    }
};
struct ResultValue{
    Field value;
    Wide numerator=0;std::uint64_t denominator=0; // nonzero for exact numeric aggregate
    bool fractional=false;
};
using Result=std::vector<ResultValue>;
bool null_result(const ResultValue& v){return !v.denominator&&is_null(v.value);}
int compare(const ResultValue& a,const ResultValue& b){
    if(a.denominator&&b.denominator){
        Wide x=a.numerator*b.denominator,y=b.numerator*a.denominator;return x<y?-1:x>y?1:0;
    }
    require(!a.denominator&&!b.denominator,"incompatible sort values");
    return a.value<b.value?-1:a.value>b.value?1:0;
}
std::string format_result(const ResultValue& v){
    if(!v.denominator)return show(v.value);
    if(!v.fractional)return wide_text(v.numerator);
    // Decimal display rounded to 6 places, ties away from zero.
    Wide n=v.numerator;bool neg=n<0;if(neg)n=-n;
    Wide scaled=(n*1000000+v.denominator/2)/v.denominator;
    std::string out=wide_text(scaled/1000000),frac=wide_text(scaled%1000000);
    frac.insert(frac.begin(),6-frac.size(),'0');
    return (neg&&scaled?"-":"")+out+"."+frac;
}
struct Sort{std::size_t col;bool desc;bool nulls_first;};
enum class JoinKind{nested,index,hash};
struct Join{
    std::string left,right,left_alias,right_alias;
    Schema ls,rs;
    std::size_t lc=0,rc=0;
    bool outer=false;
    JoinKind kind=JoinKind::hash;
    bool explicit_kind=false;
};
struct JoinStats{std::size_t left_rows=0,right_rows=0,comparisons=0,probes=0,index_entries=0,joined=0;};
constexpr std::size_t join_row_limit=65536,join_work_limit=20000000,join_bytes_limit=128*1024*1024;
bool numeric(Type t){return t==Type::integer||t==Type::bigint;}
bool indexed_join(const Schema& s,std::size_t col){
    if(col==s.pk||!s.columns[col].index_name.empty())return true;
    return std::any_of(s.ordered.begin(),s.ordered.end(),[&](const auto& idx){return idx.cols.front()==col;});
}
std::string join_name(JoinKind k){return k==JoinKind::nested?"Nested Loop":k==JoinKind::index?"Index Nested Loop":"Hash";}
struct FieldHash{
    std::size_t operator()(const Field& f)const{
        return std::visit([](const auto& v)->std::size_t{
            using T=std::decay_t<decltype(v)>;
            if constexpr(std::is_same_v<T,std::monostate>)return 0;
            else return std::hash<T>{}(v);
        },f)^f.index();
    }
};
template<class Consumer>void visit_join_rows(Engine::Transaction& tx,const Join& j,const Predicates& filters,JoinStats& stats,Consumer consume){
    Predicates left_filters,right_filters;
    // Keep outer-join null extension semantics. Only push filters to
    // the right for implicit inner hash joins; explicit methods unchanged.
    if(!j.outer&&!j.explicit_kind&&j.kind==JoinKind::hash){
        for(auto f:filters){
            if(f.col<j.ls.columns.size())left_filters.push_back(std::move(f));
            else{f.col-=j.ls.columns.size();right_filters.push_back(std::move(f));}
        }
    }
    auto left=select_rows(tx,j.left,j.ls,left_filters,plan(j.ls,left_filters));
    stats.left_rows=left.size();
    std::map<Value,Row> right;
    std::unordered_map<Field,std::vector<const Row*>,FieldHash> hash;
    if(j.kind!=JoinKind::index){
        ScanStats scan;right=select_rows(tx,j.right,j.rs,right_filters,plan(j.rs,right_filters),&scan);stats.right_rows=scan.visited;stats.index_entries=scan.index_entries;
        if(j.kind==JoinKind::hash)for(const auto& [id,row]:right){(void)id;if(!is_null(row[j.rc]))hash[row[j.rc]].push_back(&row);}
    }
    std::size_t bytes=0;
    auto emit=[&](const Row& a,const Row* b){
        require(stats.joined<join_row_limit,"join output row limit");++stats.joined;
        Row row=a;
        if(b)row.insert(row.end(),b->begin(),b->end());else row.resize(a.size()+j.rs.columns.size());
        if(!matches(row,filters))return;
        bytes+=row.size()*sizeof(Field);for(const auto& f:row)if(auto v=std::get_if<std::string>(&f))bytes+=v->size();
        require(bytes<=join_bytes_limit,"join materialization byte limit");
        consume(static_cast<Value>(stats.joined),std::move(row));
    };
    for(const auto& [id,a]:left){
        (void)id;const auto& v=a[j.lc];bool matched=false;
        if(!is_null(v)){
            if(j.kind==JoinKind::nested){
                for(const auto& [rid,b]:right){
                    (void)rid;require(++stats.comparisons<=join_work_limit,"nested join comparison limit");
                    if(!is_null(b[j.rc])&&v==b[j.rc]){matched=true;emit(a,&b);}
                }
            }else if(j.kind==JoinKind::hash){
                ++stats.probes;auto i=hash.find(v);
                if(i!=hash.end())for(auto* b:i->second){matched=true;emit(a,b);}
            }else{
                ++stats.probes;Predicates eq{{j.rc,"=",v}};
                auto path=plan(j.rs,eq);require(path.access!=Access::full,"join index unavailable");
                ScanStats scan;auto hits=select_rows(tx,j.right,j.rs,eq,path,&scan);
                stats.right_rows+=scan.visited;stats.index_entries+=scan.index_entries;
                for(const auto& [rid,b]:hits){(void)rid;matched=true;emit(a,&b);}
            }
        }
        if(j.outer&&!matched)emit(a,nullptr);
    }
}
std::map<Value,Row> join_rows(Engine::Transaction& tx,const Join& j,const Predicates& filters,JoinStats& stats){
    std::map<Value,Row> rows;
    visit_join_rows(tx,j,filters,stats,[&](Value id,Row row){rows.emplace(id,std::move(row));});
    return rows;
}
std::string unqualified(const std::string& n){auto i=n.find('.');return i==std::string::npos?n:n.substr(i+1);}

std::string execute_select(Parser& p,Engine::Transaction& tx,bool explaining,bool analyze,WireResult* wire){
    bool all=p.take("*");std::vector<RawProjection> raw;
    if(!all){
        do{
            auto name=p.name();RawProjection item;
            if(p.take("(")){
                item.agg=aggregate(name);require(item.agg!=Agg::none,"unsupported aggregate");
                item.star=p.take("*");require(!item.star||item.agg==Agg::count,"only COUNT accepts *");
                if(!item.star)item.col=p.reference();
                p.expect(")");
            }else{item.col=name;if(p.take("."))item.col+="."+p.name();}
            if(p.take("as"))item.alias=p.name();
            raw.push_back(std::move(item));require(raw.size()<=64,"projection limit");
        }while(p.take(","));
    }
    p.expect("from");auto t=p.name();Blob descriptor;auto s=schema(tx,t,p.describing()?&descriptor:nullptr);
    std::string alias=t;if(p.take("as"))alias=p.name();
    std::optional<Join> join;
    bool outer=p.take("left");if(outer)p.take("outer");
    bool inner=!outer&&p.take("inner");
    if(outer||inner||(p.pos<p.tokens.size()&&p.tokens[p.pos]=="join")){
        p.expect("join");auto rt=p.name();auto rs=schema(tx,rt);auto ra=rt;if(p.take("as"))ra=p.name();
        require(alias!=ra,"duplicate table alias");
        Join j;j.left=t;j.right=rt;j.left_alias=alias;j.right_alias=ra;j.ls=s;j.rs=rs;j.outer=outer;
        for(auto& c:s.columns)c.name=alias+"."+c.name;
        for(auto c:rs.columns){c.name=ra+"."+c.name;if(outer)c.notnull=false;s.columns.push_back(std::move(c));}
        p.expect("on");auto x=s.index(p.reference());p.expect("=");auto y=s.index(p.reference());
        auto width=j.ls.columns.size();require((x<width)!=(y<width),"JOIN ON must connect opposite tables");
        if(x>=width)std::swap(x,y);
        j.lc=x;j.rc=y-width;
        auto lt=j.ls.columns[j.lc].type,rtype=j.rs.columns[j.rc].type;
        require(lt==rtype||(numeric(lt)&&numeric(rtype)),"incompatible join column types");
        j.kind=indexed_join(j.rs,j.rc)?JoinKind::index:JoinKind::hash;
        if(p.take("using")){
            j.explicit_kind=true;
            if(p.take("nested"))j.kind=JoinKind::nested;
            else if(p.take("hash"))j.kind=JoinKind::hash;
            else{p.expect("index");j.kind=JoinKind::index;}
        }
        require(j.kind!=JoinKind::index||indexed_join(j.rs,j.rc),"right join column requires index");
        join=std::move(j);
    }else{for(auto& c:s.columns)c.name=alias+"."+c.name;}
    std::vector<Projection> proj;
    if(all)for(std::size_t i=0;i<s.columns.size();++i)proj.push_back({Agg::none,i,false,unqualified(s.columns[i].name)});
    else for(const auto& item:raw){
        auto col=item.star?no_col:s.index(item.col);
        if(item.agg==Agg::sum||item.agg==Agg::avg)require(s.columns[col].type==Type::integer||s.columns[col].type==Type::bigint,"SUM/AVG require numeric column");
        std::string label=item.alias.empty()?(item.agg==Agg::none?unqualified(item.col):agg_name(item.agg)):item.alias;
        proj.push_back({item.agg,col,item.star,std::move(label)});
    }
    std::vector<Operand> operands;
    auto filters=predicates(p,s,p.describing()?&operands:nullptr);
    // For broad inner joins with right-side filtering, build a hash table
    // of filtered right rows rather than performing repeated index probes.
    // Explicit USING remains a reproducible research override.
    if(join&&!join->outer&&!join->explicit_kind&&std::any_of(filters.begin(),filters.end(),[&](const auto& f){return f.col>=join->ls.columns.size();}))join->kind=JoinKind::hash;
    std::vector<std::size_t> groups;
    if(p.take("group")){
        p.expect("by");do{auto i=s.index(p.reference());require(std::find(groups.begin(),groups.end(),i)==groups.end(),"duplicate GROUP BY column");groups.push_back(i);}while(p.take(","));
    }
    bool grouped=!groups.empty()||std::any_of(proj.begin(),proj.end(),[](const auto& x){return x.agg!=Agg::none;});
    if(grouped)for(const auto& x:proj)if(x.agg==Agg::none)require(std::find(groups.begin(),groups.end(),x.col)!=groups.end(),"nonaggregate column must be grouped");
    std::vector<Sort> sorts;
    if(p.take("order")){
        p.expect("by");
        do{
            auto name=p.reference();std::size_t i=no_col;
            std::optional<std::size_t> qualified;if(name.find('.')!=std::string::npos)qualified=s.index(name);
            for(std::size_t j=0;j<proj.size();++j)if(qualified?(proj[j].agg==Agg::none&&proj[j].col==*qualified):proj[j].label==name){require(i==no_col,"ambiguous ORDER BY label");i=j;}
            require(i!=no_col,"ORDER BY requires projected column or alias");
            bool desc=p.take("desc");if(!desc)p.take("asc");
            bool first=desc;
            if(p.take("nulls")){if(p.take("first"))first=true;else{p.expect("last");first=false;}}
            sorts.push_back({i,desc,first});
        }while(p.take(","));
    }
    std::size_t limit=std::numeric_limits<std::size_t>::max(),offset=0;
    bool has_limit=p.take("limit");
    if(has_limit){auto n=p.integer();require(n>=0,"negative LIMIT");limit=static_cast<std::size_t>(n);}
    bool has_offset=p.take("offset");
    if(has_offset){auto n=p.integer();require(n>=0,"negative OFFSET");offset=static_cast<std::size_t>(n);}
    p.end();
    if(wire){
        if(explaining)wire->columns={{"QUERY PLAN",25,-1}};
        else{
        for(const auto& x:proj){
            WireColumn col{x.label,25,-1};
            if(x.agg==Agg::count){col.oid=20;col.size=8;}
            else if(x.agg==Agg::sum||x.agg==Agg::avg)col.oid=1700;
            else{
                switch(s.columns[x.col].type){
                    case Type::bigint:col.oid=20;col.size=8;break;
                    case Type::integer:col.oid=23;col.size=4;break;
                    case Type::boolean:col.oid=16;col.size=1;break;
                    case Type::text:break;
                }
            }
            wire->columns.push_back(std::move(col));
        }
        }
    }
    if(p.describing()){
        if(!explaining&&!join&&!grouped&&sorts.empty()&&!has_limit&&!has_offset
           &&filters.size()==1&&filters[0].col==s.pk&&filters[0].op=="="&&operands.size()==1){
            auto cached=std::make_shared<PreparedPlan>(PreparedPlan::Kind::select,t,std::move(descriptor),std::move(s));
            cached->point=std::move(operands[0]);for(const auto& x:proj)cached->columns.push_back(x.col);
            p.prepared->plan=std::move(cached);
        }
        return "";
    }
    if(p.prepared)require(wire&&wire->columns==p.prepared->columns,"prepared statement schema changed");
    auto chosen=join?Plan{}:plan(s,filters);
    bool index_order=false,reverse=false;
    if(!join&&!grouped&&!sorts.empty()&&chosen.access!=Access::empty&&chosen.access!=Access::primary){
        Plan best;bool found=false;
        for(std::size_t i=0;i<s.ordered.size();++i){
            auto candidate=bounds(s,filters,i);
            const auto& idx=s.ordered[i];std::vector<std::size_t> order(idx.cols.begin()+candidate.equalities,idx.cols.end());order.push_back(s.pk);
            bool desc=sorts.front().desc;
            // All varying ordered fields must use the same direction. Nulls
            // are physically last ascending and first descending.
            std::size_t j=0;bool compatible=true;
            for(const auto& sort:sorts){
                auto col=proj[sort.col].col;
                if(std::find(idx.cols.begin(),idx.cols.begin()+candidate.equalities,col)!=idx.cols.begin()+candidate.equalities)continue;
                if(j>=order.size()||order[j++]!=col||sort.desc!=desc||(!s.columns[col].notnull&&sort.nulls_first!=desc)){compatible=false;break;}
            }
            if(compatible&&j>0&&(!found||candidate.score>best.score)){best=std::move(candidate);found=true;reverse=desc;}
        }
        if(found){chosen=std::move(best);index_order=true;}
    }
    auto description=join?join_name(join->kind)+(join->outer?" Left Join":" Inner Join"):explain(s,filters,chosen);
    if(grouped)description+="\nAggregate";
    if(index_order)description+=reverse?"\nIndex Order DESC":"\nIndex Order ASC";
    else if(!sorts.empty())description+="\nSort";
    if(limit!=std::numeric_limits<std::size_t>::max()||offset)description+="\nLimit/Offset";
    auto explain_result=[&](std::string text){
        if(wire){wire->columns={{"QUERY PLAN",25,-1}};wire->rows.push_back({text});wire->tag="EXPLAIN";}
        return text;
    };
    if(explaining&&!analyze)return explain_result(description);
    auto start=std::chrono::steady_clock::now();ScanStats stats;JoinStats js;
    std::map<Value,Row> rows;
    std::vector<Result> result;
    std::size_t matched=0;
    std::map<Row,std::vector<Acc>> states;
    if(grouped&&groups.empty())states.emplace(Row{},std::vector<Acc>(proj.size()));
    auto accumulate=[&](const Row& row){
        ++matched;
        Row g;for(auto i:groups)g.push_back(row[i]);
        auto [it,inserted]=states.try_emplace(std::move(g),proj.size());(void)inserted;
        for(std::size_t i=0;i<proj.size();++i)it->second[i].add(proj[i],row);
    };
    if(index_order){
        auto cap=limit>std::numeric_limits<std::size_t>::max()-offset?std::numeric_limits<std::size_t>::max():limit+offset;
        if(!limit)cap=0;
        auto ordered=ordered_rows(tx,t,s,filters,chosen,reverse,cap,&stats);matched=ordered.size();
        for(const auto& [pk,row]:ordered){(void)pk;Result r;for(const auto& x:proj)r.push_back({row[x.col],0,0});result.push_back(std::move(r));}
    }else if(grouped){
        if(join){
            visit_join_rows(tx,*join,filters,js,[&](Value,const Row& row){accumulate(row);});
            stats.visited=js.left_rows+js.right_rows;stats.index_entries=js.index_entries;
        }else if(chosen.access==Access::full){
            tx.visit_prefix(prefix(t),[&](const std::string& k,const Blob& b){
                ++stats.visited;auto row=stored_row(s,t,k,b);if(matches(row,filters))accumulate(row);
            });
        }else{
            rows=select_rows(tx,t,s,filters,chosen,&stats);
            for(const auto& [pk,row]:rows){(void)pk;accumulate(row);}
        }
    }else{
        if(join){rows=join_rows(tx,*join,filters,js);stats.visited=js.left_rows+js.right_rows;stats.index_entries=js.index_entries;}
        else rows=select_rows(tx,t,s,filters,chosen,&stats);
        matched=rows.size();
    }
    if(index_order){}
    else if(!grouped){
        for(const auto& [pk,row]:rows){(void)pk;Result r;for(const auto& x:proj)r.push_back({row[x.col],0,0});result.push_back(std::move(r));}
    }else{
        for(const auto& [g,accs]:states){
            Result r;
            for(std::size_t i=0;i<proj.size();++i){
                const auto& x=proj[i];const auto& a=accs[i];
                if(x.agg==Agg::none)r.push_back({g[std::find(groups.begin(),groups.end(),x.col)-groups.begin()],0,0});
                else if(x.agg==Agg::count)r.push_back({{},Wide(a.count),1});
                else if(!a.count)r.push_back({{},0,0});
                else if(x.agg==Agg::sum)r.push_back({{},a.sum,1});
                else if(x.agg==Agg::avg)r.push_back({{},a.sum,a.count,true});
                else r.push_back({a.extreme,0,0});
            }
            result.push_back(std::move(r));
        }
    }
    if(!index_order&&!sorts.empty())std::stable_sort(result.begin(),result.end(),[&](const Result& a,const Result& b){
        for(const auto& sort:sorts){
            const auto& x=a[sort.col];const auto& y=b[sort.col];
            bool nx=null_result(x),ny=null_result(y);
            if(nx!=ny)return nx==sort.nulls_first;
            if(nx)continue;
            int c=compare(x,y);if(c)return sort.desc?c>0:c<0;
        }
        return false;
    });
    auto begin=std::min(offset,result.size());auto count=std::min(limit,result.size()-begin);
    if(analyze){
        auto elapsed=std::chrono::duration_cast<std::chrono::nanoseconds>(std::chrono::steady_clock::now()-start).count();
        std::ostringstream o;o<<description<<"\nrows_visited="<<stats.visited<<"\nindex_entries="<<stats.index_entries<<"\nrows_matched="<<matched<<"\nrows_before_limit="<<result.size()<<"\nrows_returned="<<count<<"\nexecution_ns="<<elapsed;if(index_order&&limit!=std::numeric_limits<std::size_t>::max())o<<"\nlimit_pushdown=true";if(join)o<<"\nleft_rows="<<js.left_rows<<"\nright_rows_visited="<<js.right_rows<<"\njoin_comparisons="<<js.comparisons<<"\njoin_probes="<<js.probes<<"\njoined_rows="<<js.joined;return explain_result(o.str());
    }
    if(wire){
        wire->rows.reserve(count);
        for(std::size_t j=begin;j<begin+count;++j){
            std::vector<std::optional<std::string>> row;
            for(const auto& v:result[j]){
                if(null_result(v))row.emplace_back();
                else if(auto x=std::get_if<std::string>(&v.value))row.emplace_back(*x);
                else if(auto x=std::get_if<bool>(&v.value))row.emplace_back(*x?"t":"f");
                else row.emplace_back(format_result(v));
            }
            wire->rows.push_back(std::move(row));
        }
        wire->tag="SELECT "+std::to_string(count);return wire->tag;
    }
    std::ostringstream o;
    for(std::size_t i=0;i<proj.size();++i){if(i)o<<'\t';o<<proj[i].label;}o<<'\n';
    for(std::size_t j=begin;j<begin+count;++j){const auto& r=result[j];for(std::size_t i=0;i<r.size();++i){if(i)o<<'\t';o<<format_result(r[i]);}o<<'\n';}
    o<<"("<<count<<" rows)";return o.str();
}
// Exact serialized catalog comparison is snapshot-local (including own DDL).
// Do not mutate/refresh the plan on mismatch: an older pinned snapshot may still
// legitimately use it. The generic parser handles changed schemas and metadata.
std::optional<std::string> run_cached(Engine::Transaction& tx,const WirePreparation& prep,const WireValues& values,WireResult& wire){
    const auto& c=*prep.plan;
    if(tx.read_blob(c.catalog_key)!=c.descriptor)return std::nullopt;
    const auto& s=c.schema;
    BlobWrites changes;
    if(c.kind==PreparedPlan::Kind::insert){
        for(const auto& operands:c.insert_rows){
            Row row(s.columns.size());
            for(std::size_t i=0;i<c.columns.size();++i){auto col=c.columns[i];row[col]=resolve(operands[i],s.columns[col],prep,values);}
            auto blob=encode_row(s,row);auto k=key(c.table,std::get<Value>(row[s.pk]));
            require(!changes.contains(k)&&!tx.read_blob(k),"duplicate primary key");
            changes.emplace(std::move(k),std::move(blob));index_changes(changes,s,nullptr,&row);
        }
        tx.watch_key(c.catalog_key);tx.apply_blob(std::move(changes));return "INSERT "+std::to_string(c.insert_rows.size());
    }
    // Validate assignments even when the predicate will match no rows.
    std::vector<std::pair<std::size_t,Field>> updates;
    for(const auto& [i,operand]:c.assignments)updates.emplace_back(i,resolve(operand,s.columns[i],prep,values));
    auto pk=s.columns[s.pk];pk.notnull=false;
    auto id=resolve(c.point,pk,prep,values);
    if(c.kind==PreparedPlan::Kind::select)wire.columns=prep.columns;
    bool found=false;
    if(!is_null(id)){
        auto k=key(c.table,std::get<Value>(id));
        if(auto b=tx.read_blob(k)){
            found=true;auto row=stored_row(s,c.table,k,*b);
            if(c.kind==PreparedPlan::Kind::select){
                auto& out=wire.rows.emplace_back();out.reserve(c.columns.size());
                for(auto i:c.columns){
                    const auto& f=row[i];
                    if(is_null(f))out.emplace_back();
                    else if(auto v=std::get_if<std::string>(&f))out.emplace_back(*v);
                    else if(auto v=std::get_if<bool>(&f))out.emplace_back(*v?"t":"f");
                    else out.emplace_back(std::to_string(std::get<Value>(f)));
                }
            }else if(c.kind==PreparedPlan::Kind::update){
                auto next=row;for(auto& [i,v]:updates)next[i]=std::move(v);
                changes[k]=encode_row(s,next);index_changes(changes,s,&row,&next);
            }else{changes[k]=std::nullopt;index_changes(changes,s,&row,nullptr);}
        }
    }
    if(c.kind!=PreparedPlan::Kind::select){tx.watch_key(c.catalog_key);tx.apply_blob(std::move(changes));}
    return std::string(c.kind==PreparedPlan::Kind::select?"SELECT ":c.kind==PreparedPlan::Kind::update?"UPDATE ":"DELETE ")+(found?"1":"0");
}
std::string statement(Parser& p,Engine::Transaction& tx,WireResult* wire){
    if(p.take("create")&&p.take("index")){
        auto name=p.name();p.expect("on");auto t=p.name();auto s=schema(tx,t);
        p.expect("(");OrderedIndex idx{name,{}};
        do{idx.cols.push_back(s.index(p.name()));}while(p.take(","));
        p.expect(")");p.end();require(!tx.read_blob("n:"+name),"index name already exists");
        s.ordered.push_back(idx);validate_schema(s);
        if(p.describing())return "CREATE INDEX";
        BlobWrites changes;changes[catalog(t)]=encode_schema(s);changes["n:"+name]=t;
        tx.watch_prefix(prefix(t));
        for(const auto& [k,b]:tx.scan_blob(prefix(t))){
            auto row=stored_row(s,t,k,*b);changes[ordered_key(idx,s,row)]=Blob{};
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
        p.expect(")");p.end();validate_schema(s);require(!tx.read_blob(catalog(t)),"table already exists");if(p.describing())return "CREATE TABLE";tx.write_blob(catalog(t),encode_schema(s));return "CREATE TABLE";
    }
    if(p.take("drop")){
        bool index=p.take("index");if(!index)p.expect("table");
        auto name=p.name();p.end();
        std::string t=name;
        if(index){auto owner=tx.read_blob("n:"+name);require(owner.has_value(),"index does not exist");t=*owner;}
        auto s=schema(tx,t);if(p.describing())return index?"DROP INDEX":"DROP TABLE";BlobWrites changes;
        // Deleting an index must tombstone its physical keys, not just its name.
        // Old snapshots still see the previous catalog and index versions.
        auto remove_index=[&](const std::string& n,const std::string& pref){
            changes["n:"+n]=std::nullopt;
            for(const auto& [k,v]:tx.scan_blob(pref)){(void)v;changes[k]=std::nullopt;}
        };
        bool found=false;
        for(auto& c:s.columns)if(!c.index_name.empty()&&(!index||c.index_name==name)){
            remove_index(c.index_name,"x:"+c.index_name+":");c.index_name.clear();found=true;
        }
        for(auto it=s.ordered.begin();it!=s.ordered.end();){
            if(!index||it->name==name){remove_index(it->name,ordered_prefix(*it));it=s.ordered.erase(it);found=true;}
            else ++it;
        }
        if(index){require(found,"index catalog mismatch");changes[catalog(t)]=encode_schema(s);}
        else{
            for(const auto& [k,v]:tx.scan_blob(prefix(t))){(void)v;changes[k]=std::nullopt;}
            changes[catalog(t)]=std::nullopt;
        }
        // Reject stale DDL if any row changed after its snapshot. Conversely, DML
        // watches the catalog so it cannot commit against a dropped descriptor.
        tx.watch_prefix(prefix(t));tx.apply_blob(std::move(changes));
        return index?"DROP INDEX":"DROP TABLE";
    }
    if(p.take("insert")){
        p.expect("into");auto t=p.name();Blob descriptor;auto s=schema(tx,t,p.describing()?&descriptor:nullptr);std::vector<std::size_t> cols;
        if(p.take("(")){do{auto i=s.index(p.name());require(std::find(cols.begin(),cols.end(),i)==cols.end(),"duplicate insert column");cols.push_back(i);}while(p.take(","));p.expect(")");}
        else for(std::size_t i=0;i<s.columns.size();++i)cols.push_back(i);
        p.expect("values");BlobWrites changes;std::size_t count=0;
        std::vector<std::vector<Operand>> insert_rows;
        // Parse and validate the entire statement before mutating the transaction.
        do{
            p.expect("(");Row row(s.columns.size());
            std::vector<Operand>* captured=p.describing()?&insert_rows.emplace_back():nullptr;
            for(std::size_t j=0;j<cols.size();++j){if(j)p.expect(",");row[cols[j]]=literal(p,s.columns[cols[j]],captured?&captured->emplace_back():nullptr);}
            p.expect(")");auto blob=encode_row(s,row);if(p.describing()){++count;continue;}auto k=key(t,std::get<Value>(row[s.pk]));
            require(!changes.contains(k)&&!tx.read_blob(k),"duplicate primary key");
            changes.emplace(std::move(k),std::move(blob));index_changes(changes,s,nullptr,&row);++count;
        }while(p.take(","));
        p.end();if(p.describing()){
            auto cached=std::make_shared<PreparedPlan>(PreparedPlan::Kind::insert,t,std::move(descriptor),std::move(s));
            cached->columns=std::move(cols);cached->insert_rows=std::move(insert_rows);p.prepared->plan=std::move(cached);return "INSERT";
        }tx.watch_key(catalog(t));tx.apply_blob(std::move(changes));return "INSERT "+std::to_string(count);
    }
    if(p.take("update")){
        auto t=p.name();Blob descriptor;auto s=schema(tx,t,p.describing()?&descriptor:nullptr);p.expect("set");std::map<std::size_t,Field> updates;
        std::vector<std::pair<std::size_t,Operand>> assignments;
        do{auto i=s.index(p.name());require(i!=s.pk,"cannot update primary key");p.expect("=");auto v=literal(p,s.columns[i],p.describing()?&assignments.emplace_back(i,Operand{}).second:nullptr);require(updates.emplace(i,std::move(v)).second,"duplicate assignment");}while(p.take(","));
        std::vector<Operand> operands;auto filters=predicates(p,s,p.describing()?&operands:nullptr);require(!filters.empty(),"UPDATE requires WHERE");p.end();
        if(p.describing()){
            if(filters.size()==1&&filters[0].col==s.pk&&filters[0].op=="="&&operands.size()==1){
                auto cached=std::make_shared<PreparedPlan>(PreparedPlan::Kind::update,t,std::move(descriptor),std::move(s));
                cached->point=std::move(operands[0]);cached->assignments=std::move(assignments);p.prepared->plan=std::move(cached);
            }
            return "UPDATE";
        }
        auto rows=select_rows(tx,t,s,filters,plan(s,filters));BlobWrites changes;
        for(const auto& [pk,old]:rows){auto next=old;for(const auto& [i,v]:updates)next[i]=v;changes[key(t,pk)]=encode_row(s,next);index_changes(changes,s,&old,&next);}
        tx.watch_key(catalog(t));tx.apply_blob(std::move(changes));return "UPDATE "+std::to_string(rows.size());
    }
    if(p.take("delete")){
        p.expect("from");auto t=p.name();Blob descriptor;auto s=schema(tx,t,p.describing()?&descriptor:nullptr);std::vector<Operand> operands;auto filters=predicates(p,s,p.describing()?&operands:nullptr);require(!filters.empty(),"DELETE requires WHERE");p.end();
        if(p.describing()){
            if(filters.size()==1&&filters[0].col==s.pk&&filters[0].op=="="&&operands.size()==1){
                auto cached=std::make_shared<PreparedPlan>(PreparedPlan::Kind::erase,t,std::move(descriptor),std::move(s));
                cached->point=std::move(operands[0]);p.prepared->plan=std::move(cached);
            }
            return "DELETE";
        }
        auto rows=select_rows(tx,t,s,filters,plan(s,filters));BlobWrites changes;
        for(const auto& [pk,row]:rows){changes[key(t,pk)]=std::nullopt;index_changes(changes,s,&row,nullptr);}
        tx.watch_key(catalog(t));tx.apply_blob(std::move(changes));return "DELETE "+std::to_string(rows.size());
    }
    bool explaining=p.take("explain");bool analyze=explaining&&p.take("analyze");
    if(p.take("select"))return execute_select(p,tx,explaining,analyze,wire);
    require(!explaining,"EXPLAIN supports SELECT only");
    if(p.take("show")){
        require(!wire,"SHOW through wire is not implemented; use SQL SELECT or CLI catalog commands");
        if(p.take("indexes")){p.expect("from");auto t=p.name();p.end();auto s=schema(tx,t);std::ostringstream o;o<<"index\tcolumn\n";for(const auto& c:s.columns)if(!c.index_name.empty())o<<c.index_name<<'\t'<<c.name<<'\n';for(const auto& idx:s.ordered){o<<idx.name<<'\t';for(std::size_t i=0;i<idx.cols.size();++i){if(i)o<<',';o<<s.columns[idx.cols[i]].name;}o<<'\n';}return o.str();}
        p.expect("tables");p.end();std::ostringstream o;o<<"table\n";auto names=tx.scan_blob("c:");
        for(const auto& [k,v]:names){(void)decode_schema(*v);o<<k.substr(2)<<'\n';}o<<"("<<names.size()<<" tables)";return o.str();
    }
    if(p.take("describe")){
        require(!wire,"DESCRIBE through wire is not implemented");
        auto t=p.name();p.end();auto s=schema(tx,t);std::ostringstream o;o<<"column\ttype\tnot_null\tprimary_key\n";
        for(const auto& c:s.columns){const char* type=c.type==Type::bigint?"BIGINT":c.type==Type::integer?"INTEGER":c.type==Type::boolean?"BOOLEAN":"TEXT";o<<c.name<<'\t'<<type<<'\t'<<(c.notnull?"true":"false")<<'\t'<<(c.pk?"true":"false")<<'\n';}o<<"("<<s.columns.size()<<" columns)";return o.str();
    }
    throw std::runtime_error("unsupported SQL statement");
}
}
std::string Session::execute_impl(const std::string& sql,WireResult* wire,WirePreparation* prep,const WireValues* values){
    Parser p(sql,prep,values);
    if(p.take("begin")){
        p.end();if(p.describing())return "BEGIN";
        if(active&&implicit){implicit=false;return "BEGIN";}
        require(!active,"transaction already active");active.reset(new Engine::Transaction(engine.begin()));return "BEGIN";
    }
    if(p.take("commit")){
        p.end();if(p.describing())return "COMMIT";
        require(bool(active),"no active transaction");auto c=active->commit();active.reset();implicit=false;require(c.ok,"transaction conflict or capacity limit");return "COMMIT "+std::to_string(c.lsn);
    }
    if(p.take("rollback")){
        p.end();if(p.describing())return "ROLLBACK";
        require(bool(active),"no active transaction");active->rollback();active.reset();implicit=false;return "ROLLBACK";
    }
    auto run=[&](Engine::Transaction& tx){
        if(plan_cache&&prep&&values&&prep->plan&&wire)if(auto result=run_cached(tx,*prep,*values,*wire))return *result;
        return statement(p,tx,wire);
    };
    if(active)return run(*active);
    auto tx=engine.begin();auto result=run(tx);
    if(p.describing())tx.rollback();else require(tx.commit().ok,"transaction conflict or capacity limit");
    return result;
}
std::string Session::execute(const std::string& sql){return execute_impl(sql,nullptr);}
static void wire_tag(WireResult& result,std::string tag){
    if(result.tag.empty()){
        if(tag.starts_with("INSERT "))tag="INSERT 0 "+tag.substr(7);
        else if(tag.starts_with("COMMIT "))tag="COMMIT";
        result.tag=std::move(tag);
    }
}
WireResult Session::execute_wire(const std::string& sql){
    WireResult result;wire_tag(result,execute_impl(sql,&result));return result;
}
WirePreparation Session::prepare_wire(const std::string& sql,std::vector<std::uint32_t> types){
    require(types.size()<=max_parameters,"parameter count limit");
    for(auto oid:types)require(!oid||supported_oid(oid),"unsupported parameter type");
    WirePreparation prep{sql,std::move(types),{}, {},nullptr};WireResult meta;
    execute_impl(sql,&meta,&prep);prep.columns=std::move(meta.columns);return prep;
}
WireResult Session::execute_prepared(WirePreparation& prep,const WireValues& values){
    require(values.size()==prep.parameter_types.size(),"parameter count mismatch");
    // Execute a compiled subset only after checking the exact snapshot catalog;
    // all other queries and invalidated plans use the generic token cache.
    WireResult result;wire_tag(result,execute_impl(prep.sql,&result,&prep,&values));return result;
}
void Session::start_wire_cycle(){
    if(!active){active.reset(new Engine::Transaction(engine.begin()));implicit=true;}
}
void Session::finish_wire_cycle(bool success){
    if(!implicit)return;
    implicit=false;
    if(success){auto c=active->commit();active.reset();require(c.ok,"transaction conflict or capacity limit");}
    else{active->rollback();active.reset();}
}
}
