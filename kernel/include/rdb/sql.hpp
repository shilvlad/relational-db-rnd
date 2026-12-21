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
struct PreparedPlan;
struct WirePreparation {
    std::string sql;
    std::vector<std::uint32_t> parameter_types;
    std::vector<WireColumn> columns;
    std::vector<std::string> tokens; // generic fallback
    std::shared_ptr<const PreparedPlan> plan; // immutable, session-local compiled subset
};
class Session {
    Engine& engine;
    std::unique_ptr<Engine::Transaction> active;
    bool implicit=false;
    bool plan_cache;
    std::string execute_impl(const std::string& sql,WireResult*,WirePreparation* =nullptr,const WireValues* =nullptr);
public:
    explicit Session(Engine& e,bool cache=true):engine(e),plan_cache(cache){}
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
