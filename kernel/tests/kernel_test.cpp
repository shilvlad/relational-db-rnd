#include "rdb/sql.hpp"
#include <atomic>
#include <barrier>
#include <filesystem>
#include <iostream>
#include <random>
#include <stdexcept>
#include <thread>
#include <vector>
#include <unistd.h>
namespace {
using namespace rdb;
void check(bool v,const char* msg){if(!v)throw std::runtime_error(msg);}
template<class F>void fails(F f){bool failed=false;try{f();}catch(const std::runtime_error&){failed=true;}check(failed,"expected failure");}
struct Temp{
    std::filesystem::path path;
    Temp(){char s[]="/tmp/rdb-kernel-XXXXXX";auto* p=::mkdtemp(s);check(p!=nullptr,"mkdtemp");path=p;}
    ~Temp(){std::filesystem::remove_all(path);}
};
void dynamic_keys(){
    Temp d;
    {
        Engine e(d.path,{8,50,8});
        auto old=e.begin();
        {auto t=e.begin();t.write("x",0);t.write("negative",-7);check(t.read("x")==0&&!old.read("x"),"own insertion");check(t.commit().ok,"insert");}
        auto inserted=e.begin();
        {auto t=e.begin();t.erase("x");check(!t.read("x")&&inserted.read("x")==0,"own delete");check(t.commit().ok,"delete");}
        check(!old.read("x")&&inserted.read("x")==0,"old snapshots");
        old.write("x",12);old.write("other",1);check(!old.commit().ok,"insert-delete conflict");
        for(int i=0;i<80;++i){auto t=e.begin();t.write("x",i);t.write("other",i);check(t.commit().ok,"update");}
        check(inserted.read("x")==0&&!inserted.read("other"),"pinned across checkpoint");
        inserted.rollback();
        {auto t=e.begin();t.erase("negative");t.write("new",22);check(!t.scan("").contains("negative")&&t.scan("").at("new")==22,"own scan");t.rollback();}
        {auto t=e.begin();check(t.read("negative")==-7&&!t.read("new"),"rollback");t.erase("x");check(t.commit().ok,"tombstone");}
        {auto t=e.begin();t.write("x",-99);check(t.commit().ok,"reinsert");}
        check(e.live_keys()==3,"live keys");
    }
    {
        Engine e(d.path);auto t=e.begin();check(t.read("x")==-99&&t.read("negative")==-7&&t.read("other")==79&&t.scan("").size()==3,"recovery");
        auto ts=e.lsn();t.write("z",9);check(t.commit().lsn==ts+1,"restart LSN");
    }
}
void sql(){
    Temp d;
    {
        Engine e(d.path,{4,0,2});Session a(e),b(e);
        check(a.execute("BEGIN;")=="BEGIN","begin");
        a.execute("CREATE TABLE accounts (id BIGINT PRIMARY KEY, value BIGINT);");
        a.execute("INSERT INTO accounts VALUES (-2, -9223372036854775808);");
        fails([&]{b.execute("SELECT * FROM accounts;");});
        check(a.execute("SELECT * FROM accounts;").find("-2\t-9223372036854775808")!=std::string::npos,"read own DDL");
        a.execute("COMMIT;");
        check(b.execute("SHOW TABLES;").find("accounts")!=std::string::npos,"catalog");
        fails([&]{b.execute("INSERT INTO accounts VALUES (-2, 1);");});
        a.execute("BEGIN;");b.execute("BEGIN;");
        a.execute("INSERT INTO accounts VALUES (3, 0);");b.execute("INSERT INTO accounts VALUES (3, 7);");
        a.execute("COMMIT;");fails([&]{b.execute("COMMIT;");});
        a.execute("BEGIN;");a.execute("DELETE FROM accounts WHERE id = 3;");a.execute("UPDATE accounts SET value = 5 WHERE id = -2;");a.execute("ROLLBACK;");
        check(b.execute("SELECT * FROM accounts WHERE id = 3;").find("3\t0")!=std::string::npos,"unique and rollback");
        check(b.execute("UPDATE accounts SET value = 12 WHERE id = 3;")=="UPDATE 1","update");
        b.execute("CREATE TABLE other (id BIGINT PRIMARY KEY, value BIGINT);");
        b.execute("INSERT INTO other VALUES (3, 99);");
        fails([&]{b.execute("INSERT INTO accounts VALUES (4, 9223372036854775808);");});
        fails([&]{b.execute("DELETE FROM accounts WHERE id = 3; junk");});
        check(b.execute("DELETE FROM accounts WHERE id = 3;")=="DELETE 1","delete");
    }
    {Engine e(d.path);Session s(e);check(s.execute("SELECT * FROM accounts;")=="id\tvalue\n-2\t-9223372036854775808\n(1 rows)","SQL replay");
     check(s.execute("SELECT * FROM other;")=="id\tvalue\n3\t99\n(1 rows)","table namespaces");}
}
void typed(){
    Temp d;
    {
        Engine e(d.path,{8,50,2});Session a(e),b(e);
        a.execute("CREATE TABLE users (name TEXT NOT NULL, uid INTEGER PRIMARY KEY, enabled BOOLEAN, balance BIGINT, note TEXT);");
        a.execute("INSERT INTO users (uid, name, enabled, balance) VALUES (2147483647, 'O''Brien', true, 9223372036854775807);");
        check(a.execute("SELECT name, note, enabled FROM users WHERE uid = 2147483647;")=="name\tnote\tenabled\n'O''Brien'\tNULL\ttrue\n(1 rows)","typed projection");
        a.execute("INSERT INTO users VALUES ('', -2147483648, false, -9223372036854775808, 'NULL');");
        check(a.execute("SELECT name, note FROM users WHERE uid = -2147483648;")=="name\tnote\n''\t'NULL'\n(1 rows)","empty string vs NULL");
        fails([&]{a.execute("INSERT INTO users (uid, name) VALUES (2147483648, 'x');");});
        fails([&]{a.execute("INSERT INTO users (uid, name) VALUES (-2147483649, 'x');");});
        fails([&]{a.execute("INSERT INTO users (uid, name) VALUES (1, NULL);");});
        fails([&]{a.execute("INSERT INTO users (name) VALUES ('x');");});
        fails([&]{a.execute("INSERT INTO users (uid, name, enabled) VALUES (1, 'x', 1);");});
        fails([&]{a.execute("INSERT INTO users (uid, name, balance) VALUES (1, 'x', 9223372036854775808);");});
        fails([&]{a.execute("INSERT INTO users (uid, name) VALUES (1, '"+std::string(4096,'x')+"');");});
        fails([&]{a.execute("CREATE TABLE bad (a TEXT PRIMARY KEY);");});
        fails([&]{a.execute("CREATE TABLE bad (a INTEGER);");});
        fails([&]{a.execute("CREATE TABLE bad (a INTEGER PRIMARY KEY, b BIGINT PRIMARY KEY);");});
        fails([&]{a.execute("CREATE TABLE bad (a INTEGER PRIMARY KEY, a TEXT);");});
        fails([&]{a.execute("UPDATE users SET uid = 2 WHERE uid = 2147483647;");});
        fails([&]{a.execute("UPDATE users SET name = NULL WHERE uid = 2147483647;");});
        check(a.execute("DESCRIBE users;").find("uid\tINTEGER\ttrue\ttrue")!=std::string::npos,"describe");
        a.execute("BEGIN;");b.execute("BEGIN;");
        a.execute("UPDATE users SET note = 'new', enabled = false WHERE uid = 2147483647;");
        check(a.execute("SELECT note FROM users WHERE uid = 2147483647;").find("'new'")!=std::string::npos,"read own update");
        a.execute("COMMIT;");
        check(b.execute("SELECT note FROM users WHERE uid = 2147483647;").find("NULL")!=std::string::npos,"old typed snapshot");
        b.execute("UPDATE users SET balance = 1 WHERE uid = 2147483647;");fails([&]{b.execute("COMMIT;");});
        a.execute("BEGIN;");a.execute("UPDATE users SET note = NULL WHERE uid = 2147483647;");a.execute("ROLLBACK;");
        a.execute("BEGIN;");a.execute("CREATE TABLE ephemeral (x BIGINT PRIMARY KEY);");a.execute("INSERT INTO ephemeral VALUES (7);");a.execute("ROLLBACK;");
        fails([&]{b.execute("SELECT * FROM ephemeral;");});
        {auto t=e.begin();t.write_blob("binary",std::string("a\0b",3));check(t.read_blob("binary")==std::string("a\0b",3),"binary payload");check(t.commit().ok,"binary commit");}
    }
    {
        Engine e(d.path);Session s(e);
        check(s.execute("SELECT name, note, enabled FROM users WHERE uid = 2147483647;")=="name\tnote\tenabled\n'O''Brien'\t'new'\tfalse\n(1 rows)","typed restart");
        check(s.execute("SELECT balance FROM users WHERE uid = -2147483648;")=="balance\n-9223372036854775808\n(1 rows)","signed restart");
        auto t=e.begin();check(t.read_blob("binary")==std::string("a\0b",3),"binary restart");
    }
}
void concurrent(){
    Temp d;std::vector<std::vector<unsigned>> totals(4,std::vector<unsigned>(16));
    {
        Engine e(d.path,{8,50,32});
        std::barrier gate(5);
        std::atomic<unsigned> finished=0;
        std::vector<std::thread> writers;
        for(unsigned t=0;t<4;++t)writers.emplace_back([&,t]{
            std::mt19937 rng(t+10);gate.arrive_and_wait();
            for(unsigned i=0;i<256;++i){unsigned k=rng()%16,j=(k+1)%16;auto tx=e.begin();
                auto a="k:"+std::to_string(k),b="k:"+std::to_string(j);
                tx.write(a,tx.read(a).value_or(0)+1);tx.write(b,tx.read(b).value_or(0)+1);
                if(tx.commit().ok){++totals[t][k];++totals[t][j];}
            }
            ++finished;
        });
        gate.arrive_and_wait();
        do{auto tx=e.begin();auto before=tx.scan("k:");std::this_thread::yield();check(tx.scan("k:")==before,"repeatable range scan");}while(finished.load()!=4);
        for(auto& t:writers)t.join();
        auto tx=e.begin();for(unsigned k=0;k<16;++k){unsigned sum=0;for(auto& t:totals)sum+=t[k];check(tx.read("k:"+std::to_string(k)).value_or(0)==sum,"committed deltas");}
    }
    {Engine e(d.path);auto tx=e.begin();for(unsigned k=0;k<16;++k){unsigned sum=0;for(auto& t:totals)sum+=t[k];check(tx.read("k:"+std::to_string(k)).value_or(0)==sum,"concurrent replay");}}
}
}
int main(){try{dynamic_keys();sql();typed();concurrent();std::cout<<"PASS dynamic keys, tombstones, pinned scans, rollback, catalog, SQL PK, typed schema constraints, binary values, concurrent overlapping writes and recovery\n";return 0;}catch(const std::exception& e){std::cerr<<e.what()<<'\n';return 1;}}
