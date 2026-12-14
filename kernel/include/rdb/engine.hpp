#pragma once
#include <cstdint>
#include <filesystem>
#include <functional>
#include <map>
#include <memory>
#include <optional>
#include <string>
#include <set>
#include <vector>
#include <utility>
namespace rdb {
using Value=std::int64_t;
using Lsn=std::uint64_t;
using Writes=std::map<std::string,std::optional<Value>>;
using Blob=std::string;
using BlobWrites=std::map<std::string,std::optional<Blob>>;
inline constexpr std::size_t max_blob_bytes=4096;
struct Commit {bool ok; Lsn lsn;};
struct Metrics {std::uint64_t wal_bytes,wal_syncs,checkpoint_bytes,checkpoints;};
enum class RangeMerge {bounded,heap,paged,concat};
struct Diagnostics {std::uint64_t gc_visits,gc_removed,gc_ns,gc_pending;};
struct CommitProfile {std::uint64_t batches,requests,accepted,queue_ns,validation_ns,encode_ns,write_ns,sync_ns,install_ns,ack_ns,checkpoint_ns,background_checkpoint_ns,checkpoint_skipped;};
struct Options {std::size_t batch=16,wait_us=0,checkpoint_every=256,shards=1;RangeMerge range_merge=RangeMerge::bounded;std::size_t range_page=16;std::vector<std::string> split_keys={};bool dirty_gc=false;std::size_t gc_budget=0;bool short_publish=false;bool split_snapshots=false;bool short_writer=false;bool targeted_ack=false;bool profile_commits=false;bool background_checkpoint=false;std::size_t idle_gc_ms=0;};
class Engine {
    struct Impl;
    std::shared_ptr<Impl> p;
public:
    class Transaction {
        friend class Engine;
        std::shared_ptr<Impl> p;
        Lsn timestamp;
        bool open=true;
        BlobWrites writes;
        std::set<std::string> guards,prefix_guards;
        Transaction(std::shared_ptr<Impl>,Lsn);
        void ensure()const;
        void close();
    public:
        Transaction(const Transaction&)=delete;
        Transaction& operator=(const Transaction&)=delete;
        Transaction(Transaction&&)=delete;
        ~Transaction();
        Lsn snapshot()const{return timestamp;}
        std::optional<Value> read(const std::string&)const;
        Writes scan(const std::string& prefix)const;
        void write(const std::string&,Value);
        std::optional<Blob> read_blob(const std::string&)const;
        BlobWrites scan_blob(const std::string&)const;
        // Visitor runs under a shard read latch; must not call engine/transaction APIs.
        void visit_prefix(const std::string&,const std::function<void(const std::string&,const Blob&)>&)const;
        // Half-open bytewise range; merge snapshot and local writes in key order.
        std::vector<std::pair<std::string,Blob>> range_blob(const std::string& lower,const std::string& upper,bool reverse,std::size_t limit)const;
        void write_blob(const std::string&,Blob);
        // Opt-in commit validation for DDL/catalog synchronization.
        void watch_key(const std::string&);
        void watch_prefix(const std::string&);
        void apply_blob(BlobWrites);
        void erase(const std::string&);
        Commit commit();
        void rollback();
    };
    explicit Engine(const std::filesystem::path&,Options={});
    Engine(const Engine&)=delete;
    Engine& operator=(const Engine&)=delete;
    ~Engine();
    Transaction begin();
    Lsn lsn()const;
    Metrics metrics()const;
    Diagnostics diagnostics()const;
    CommitProfile commit_profile()const;
    std::size_t live_keys()const;
};
}
