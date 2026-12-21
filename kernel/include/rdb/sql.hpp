#pragma once
#include "rdb/engine.hpp"
namespace rdb {
struct WireColumn {std::string name;std::uint32_t oid;std::int16_t size;};
struct WireResult {
    std::vector<WireColumn> columns;
    std::vector<std::vector<std::optional<std::string>>> rows;
    std::string tag;
};
class Session {
    Engine& engine;
    std::unique_ptr<Engine::Transaction> active;
    std::string execute_impl(const std::string& sql,WireResult*);
public:
    explicit Session(Engine& e):engine(e){}
    std::string execute(const std::string& sql);
    WireResult execute_wire(const std::string& sql);
    bool in_transaction()const{return bool(active);}
};
}
