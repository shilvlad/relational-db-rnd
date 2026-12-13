#pragma once
#include "rdb/engine.hpp"
namespace rdb {
class Session {
    Engine& engine;
    std::unique_ptr<Engine::Transaction> active;
public:
    explicit Session(Engine& e):engine(e){}
    std::string execute(const std::string& sql);
};
}
