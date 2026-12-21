#pragma once
#include "rdb/engine.hpp"
namespace rdb {
struct WireColumn {std::string name;std::uint32_t oid;std::int16_t size;bool operator==(const WireColumn&)const=default;};
struct WireResult {
    std::vector<WireColumn> columns;
    std::vector<std::vector<std::optional<std::string>>> rows;
    std::string tag;
};
using WireValues=std::vector<std::optional<std::string>>;
struct WirePreparation {
    std::string sql;
    std::vector<std::uint32_t> parameter_types;
    std::vector<WireColumn> columns;
    std::vector<std::string> tokens; // session-local lexical cache; catalog and plan revalidated on Execute
};
class Session {
    Engine& engine;
    std::unique_ptr<Engine::Transaction> active;
    bool implicit=false;
    std::string execute_impl(const std::string& sql,WireResult*,WirePreparation* =nullptr,const WireValues* =nullptr);
public:
    explicit Session(Engine& e):engine(e){}
    std::string execute(const std::string& sql);
    WireResult execute_wire(const std::string& sql);
    WirePreparation prepare_wire(const std::string&,std::vector<std::uint32_t> types={});
    WireResult execute_prepared(WirePreparation&,const WireValues&);
    // Extended protocol groups share a snapshot and commit only at Sync.
    void start_wire_cycle();
    void finish_wire_cycle(bool success);
    bool in_transaction()const{return bool(active)&&!implicit;}
};
}
