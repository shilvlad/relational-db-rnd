#include "rdb/sql.hpp"
#include <iostream>
#include <charconv>
#include <stdexcept>
#include <string>
int main(int argc,char** argv){
    try{
        if(argc<2||argc%2!=0){std::cerr<<"usage: rdb-cli EXISTING_DATABASE_DIRECTORY [--checkpoint-every N] [--shards N] [--range-merge bounded|heap|paged|concat] [--range-page N] [--split-key-hex HEX (repeat)] [--gc full|dirty] [--gc-budget N] [--short-publish 0|1] [--split-snapshots 0|1] [--short-writer 0|1] [--targeted-ack 0|1] [--wait-us N] [--profile-commits 0|1] [--background-checkpoint 0|1] [--idle-gc-ms N]\n";return 2;}
        rdb::Options opts;
        for(int i=2;i<argc;i+=2){
            std::string key=argv[i],n=argv[i+1];
            if(key=="--range-merge"){
                if(n=="heap")opts.range_merge=rdb::RangeMerge::heap;
                else if(n=="paged")opts.range_merge=rdb::RangeMerge::paged;
                else if(n=="concat")opts.range_merge=rdb::RangeMerge::concat;
                else if(n=="bounded")opts.range_merge=rdb::RangeMerge::bounded;
                else throw std::runtime_error("invalid range merge");
                continue;
            }
            if(key=="--gc"){
                if(n=="dirty")opts.dirty_gc=true;
                else if(n=="full")opts.dirty_gc=false;
                else throw std::runtime_error("invalid GC mode");
                continue;
            }
            if(key=="--split-key-hex"){
                if(n.empty()||n.size()%2||n.size()>256)throw std::runtime_error("invalid split hex length");
                std::string bytes;
                for(std::size_t j=0;j<n.size();j+=2){
                    unsigned v=0;auto [end,ec]=std::from_chars(n.data()+j,n.data()+j+2,v,16);
                    if(ec!=std::errc{}||end!=n.data()+j+2||v>255)throw std::runtime_error("invalid split hex");
                    bytes.push_back(static_cast<char>(v));
                }
                opts.split_keys.push_back(std::move(bytes));continue;
            }
            std::size_t value=0;
            auto [end,ec]=std::from_chars(n.data(),n.data()+n.size(),value);
            if(ec!=std::errc{}||end!=n.data()+n.size())throw std::runtime_error("invalid option value");
            if(key=="--checkpoint-every")opts.checkpoint_every=value;
            else if(key=="--shards")opts.shards=value;
            else if(key=="--range-page")opts.range_page=value;
            else if(key=="--gc-budget")opts.gc_budget=value;
            else if(key=="--short-publish"&&value<=1)opts.short_publish=value;
            else if(key=="--split-snapshots"&&value<=1)opts.split_snapshots=value;
            else if(key=="--short-writer"&&value<=1)opts.short_writer=value;
            else if(key=="--targeted-ack"&&value<=1)opts.targeted_ack=value;
            else if(key=="--wait-us")opts.wait_us=value;
            else if(key=="--profile-commits"&&value<=1)opts.profile_commits=value;
            else if(key=="--background-checkpoint"&&value<=1)opts.background_checkpoint=value;
            else if(key=="--idle-gc-ms")opts.idle_gc_ms=value;
            else throw std::runtime_error("invalid option");
        }
        rdb::Engine engine(argv[1],opts);rdb::Session session(engine);
        bool failed=false;std::string line;
        while(std::getline(std::cin,line)){
            if(line.find_first_not_of(" \t\r\n")==std::string::npos)continue;
            if(line==".commit-profile"){
                auto m=engine.commit_profile();
                std::cout<<"{\"batches\":"<<m.batches<<",\"requests\":"<<m.requests<<",\"accepted\":"<<m.accepted<<",\"queue_ns\":"<<m.queue_ns<<",\"validation_ns\":"<<m.validation_ns<<",\"encode_ns\":"<<m.encode_ns<<",\"write_ns\":"<<m.write_ns<<",\"sync_ns\":"<<m.sync_ns<<",\"install_ns\":"<<m.install_ns<<",\"ack_ns\":"<<m.ack_ns<<",\"checkpoint_ns\":"<<m.checkpoint_ns<<",\"background_checkpoint_ns\":"<<m.background_checkpoint_ns<<",\"checkpoint_skipped\":"<<m.checkpoint_skipped<<"}\n"<<std::flush;
                continue;
            }
            if(line==".diagnostics"){
                auto m=engine.diagnostics();
                std::cout<<"{\"gc_visits\":"<<m.gc_visits<<",\"gc_removed\":"<<m.gc_removed<<",\"gc_ns\":"<<m.gc_ns<<",\"gc_pending\":"<<m.gc_pending<<"}\n"<<std::flush;
                continue;
            }
            if(line==".metrics"){
                auto m=engine.metrics();
                std::cout<<"{\"wal_bytes\":"<<m.wal_bytes<<",\"wal_syncs\":"<<m.wal_syncs<<",\"checkpoint_bytes\":"<<m.checkpoint_bytes<<",\"checkpoints\":"<<m.checkpoints<<"}\n"<<std::flush;
                continue;
            }
            try{std::cout<<session.execute(line)<<'\n'<<std::flush;}
            catch(const std::exception& e){failed=true;std::cout<<"ERROR: "<<e.what()<<'\n'<<std::flush;}
        }
        return failed?1:0;
    }catch(const std::exception& e){std::cerr<<"FATAL: "<<e.what()<<'\n';return 2;}
}
