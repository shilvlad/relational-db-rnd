#include "rdb/sql.hpp"
#include <atomic>
#include <algorithm>
#include <array>
#include <barrier>
#include <chrono>
#include <filesystem>
#include <iostream>
#include <random>
#include <stdexcept>
#include <thread>
#include <vector>
#include <unistd.h>
namespace {
using namespace rdb;
std::size_t test_shards=1;
RangeMerge test_merge=RangeMerge::bounded;
bool optimized=false,partitioned=false;
Options config(Options o={}){
    o.shards=test_shards;o.range_merge=test_merge;
    if(optimized){o.range_page=3;o.dirty_gc=true;o.gc_budget=2;o.short_publish=true;o.split_snapshots=true;o.short_writer=true;o.targeted_ack=true;}
    if(partitioned)o.split_keys={"b:1064","b:1128","b:1192","c:","k:18","p:1064","y:"};
    return o;
}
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
        Engine e(d.path,config({8,50,8}));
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
        Engine e(d.path,config());auto t=e.begin();check(t.read("x")==-99&&t.read("negative")==-7&&t.read("other")==79&&t.scan("").size()==3,"recovery");
        auto ts=e.lsn();t.write("z",9);check(t.commit().lsn==ts+1,"restart LSN");
    }
}
void sql(){
    Temp d;
    {
        Engine e(d.path,config({4,0,2}));Session a(e),b(e);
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
    {Engine e(d.path,config());Session s(e);check(s.execute("SELECT * FROM accounts;")=="id\tvalue\n-2\t-9223372036854775808\n(1 rows)","SQL replay");
     check(s.execute("SELECT * FROM other;")=="id\tvalue\n3\t99\n(1 rows)","table namespaces");}
}
void batch_and_drop(){
    Temp d;
    {
        Engine e(d.path,config({8,0,2}));Session a(e),b(e);
        a.execute("CREATE TABLE t (id BIGINT PRIMARY KEY, n INTEGER NOT NULL, label TEXT);");
        a.execute("CREATE INDEX tn ON t (n);");
        check(a.execute("INSERT INTO t (n,id,label) VALUES (10,1,'a'),(20,2,NULL),(10,3,'b');")=="INSERT 3","batch tag");
        const auto all="SELECT id FROM t WHERE n = 10 ORDER BY id;";
        check(a.execute(all)=="id\n1\n3\n(2 rows)","batch index");
        fails([&]{a.execute("INSERT INTO t VALUES (4,10,'ok'),(1,20,'duplicate');");});
        fails([&]{a.execute("INSERT INTO t VALUES (4,10,'ok'),(4,20,'duplicate');");});
        fails([&]{a.execute("INSERT INTO t VALUES (4,10,'ok'),(5,NULL,'bad');");});
        fails([&]{a.execute("INSERT INTO t VALUES (4,10,'ok'),(5,20,'bad') junk;");});
        check(a.execute("SELECT COUNT(*) FROM t;")=="count\n3\n(1 rows)","bad batch no partial effect");
        a.execute("BEGIN;");a.execute("INSERT INTO t VALUES (4,10,'prior');");
        fails([&]{a.execute("INSERT INTO t VALUES (5,10,'ok'),(4,20,'duplicate');");});
        check(a.execute(all)=="id\n1\n3\n4\n(3 rows)","prior statements preserved");
        a.execute("ROLLBACK;");
        a.execute("BEGIN;");b.execute("BEGIN;");
        a.execute("INSERT INTO t VALUES (4,10,'winner'),(5,10,'winner');");
        b.execute("INSERT INTO t VALUES (5,10,'loser'),(6,10,'loser');");
        a.execute("COMMIT;");fails([&]{b.execute("COMMIT;");});
        check(a.execute(all)=="id\n1\n3\n4\n5\n(4 rows)","conflicting batch atomic");
        // A stale DDL must not silently miss row/index changes.
        a.execute("BEGIN;");a.execute("DROP INDEX tn;");
        b.execute("INSERT INTO t VALUES (6,20,NULL);");
        fails([&]{a.execute("COMMIT;");});
        check(a.execute("EXPLAIN "+std::string(all)).find("tn")!=std::string::npos,"failed drop invisible");
        b.execute("BEGIN;");b.execute("UPDATE t SET n = 99 WHERE id = 1;");
        a.execute("DROP INDEX tn;");fails([&]{b.execute("COMMIT;");});
        check(a.execute("EXPLAIN "+std::string(all))=="Full Scan\nSort","drop plan");
        {auto tx=e.begin();check(!tx.read_blob("n:tn")&&tx.scan_blob("y:tn:").empty(),"drop physical index keys");}
        a.execute("CREATE INDEX tn ON t (n);");
        b.execute("BEGIN;");
        auto old=b.execute(all);
        a.execute("BEGIN;");a.execute("DROP INDEX tn;");a.execute("ROLLBACK;");
        check(a.execute("EXPLAIN "+std::string(all)).find("tn")!=std::string::npos,"rollback drop");
        a.execute("DROP TABLE t;");
        check(b.execute(all)==old&&b.execute("EXPLAIN "+std::string(all)).find("tn")!=std::string::npos,"pinned catalog/index");
        fails([&]{a.execute("SELECT * FROM t;");});
        b.execute("ROLLBACK;");
        {auto tx=e.begin();check(!tx.read_blob("c:t")&&!tx.read_blob("n:tn")&&tx.scan_blob("r:t:").empty()&&tx.scan_blob("y:tn:").empty(),"drop table keys");}
        a.execute("BEGIN;");a.execute("CREATE TABLE t (id BIGINT PRIMARY KEY, n INTEGER);");
        a.execute("CREATE INDEX tn ON t (n);");a.execute("INSERT INTO t VALUES (1,9),(2,9);");a.execute("COMMIT;");
        a.execute("BEGIN;");a.execute("DROP TABLE t;");b.execute("UPDATE t SET n = 8 WHERE id = 1;");
        fails([&]{a.execute("COMMIT;");});
        check(b.execute("SELECT n FROM t WHERE id = 1;")=="n\n8\n(1 rows)","stale drop table rejected");
        a.execute("BEGIN;");a.execute("DROP TABLE t;");a.execute("ROLLBACK;");
        check(b.execute("SELECT COUNT(*) FROM t;")=="count\n2\n(1 rows)","drop rollback");
        a.execute("DROP INDEX tn;");
    }
    {
        Engine e(d.path,config());Session a(e);
        check(a.execute("SELECT * FROM t ORDER BY id;")=="id\tn\n1\t8\n2\t9\n(2 rows)","batch/drop restart");
        auto tx=e.begin();check(!tx.read_blob("n:tn")&&tx.scan_blob("y:tn:").empty(),"drop restart physical");
    }
}
void typed(){
    Temp d;
    {
        Engine e(d.path,config({8,50,2}));Session a(e),b(e);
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
        Engine e(d.path,config());Session s(e);
        check(s.execute("SELECT name, note, enabled FROM users WHERE uid = 2147483647;")=="name\tnote\tenabled\n'O''Brien'\t'new'\tfalse\n(1 rows)","typed restart");
        check(s.execute("SELECT balance FROM users WHERE uid = -2147483648;")=="balance\n-9223372036854775808\n(1 rows)","signed restart");
        auto t=e.begin();check(t.read_blob("binary")==std::string("a\0b",3),"binary restart");
    }
}
void indexes(){
    Temp d;
    {
        Engine e(d.path,config({8,50,2}));Session a(e),b(e);
        a.execute("CREATE TABLE t (id BIGINT PRIMARY KEY, score INTEGER, active BOOLEAN, note TEXT);");
        a.execute("INSERT INTO t VALUES (1, 7, true, 'a');");
        a.execute("INSERT INTO t VALUES (2, 7, false, 'b');");
        a.execute("INSERT INTO t VALUES (3, NULL, NULL, 'c');");
        const auto query="SELECT id FROM t WHERE score = 7;";
        auto expected=a.execute(query);
        check(expected=="id\n1\n2\n(2 rows)"&&a.execute("EXPLAIN SELECT id FROM t WHERE score = 7;")=="Full Scan","scan baseline");
        // DDL snapshot predates a new row; range guard must reject creation.
        a.execute("BEGIN;");a.execute("CREATE INDEX scores ON t (score);");
        check(a.execute(query)==expected,"own index visible");
        b.execute("INSERT INTO t VALUES (4, 7, true, 'd');");
        fails([&]{a.execute("COMMIT;");});
        check(a.execute("EXPLAIN SELECT * FROM t WHERE score = 7;")=="Full Scan","failed DDL invisible");
        // DML planned against old catalog must abort after index publication.
        b.execute("BEGIN;");b.execute("INSERT INTO t VALUES (5, 7, true, 'e');");
        auto before=a.execute(query);
        a.execute("CREATE INDEX scores ON t (score);");
        fails([&]{b.execute("COMMIT;");});
        check(a.execute(query)==before,"index build and stale DML conflict");
        check(a.execute("EXPLAIN SELECT * FROM t WHERE score = 7;")=="Index Scan using scores","secondary plan");
        check(a.execute("EXPLAIN SELECT * FROM t WHERE score = 7 AND id = 1;")=="Primary Key Lookup","primary plan");
        check(a.execute("SELECT id FROM t WHERE score IS NULL;")=="id\n3\n(1 rows)","indexed null");
        check(a.execute("SELECT id FROM t WHERE score = NULL;")=="id\n(0 rows)","null comparison");
        check(a.execute("SELECT id FROM t WHERE score >= 7 AND active = true;")=="id\n1\n4\n(2 rows)","range and conjunction");
        check(a.execute("SELECT id FROM t WHERE note <> 'a';")=="id\n2\n3\n4\n(3 rows)","text comparison");
        a.execute("CREATE INDEX flags ON t (active);");
        fails([&]{a.execute("CREATE INDEX notes ON t (note);");});
        fails([&]{a.execute("CREATE INDEX scores ON t (active);");});
        check(a.execute("SHOW INDEXES FROM t;").find("flags\tactive")!=std::string::npos,"index catalog");
        b.execute("BEGIN;");auto old=b.execute(query);
        a.execute("BEGIN;");check(a.execute("UPDATE t SET score = 8, active = false WHERE score = 7 AND active = true;")=="UPDATE 2","multirow update");
        check(a.execute(query)=="id\n2\n(1 rows)","own index maintenance");
        a.execute("ROLLBACK;");check(a.execute(query)==before,"index rollback");
        check(a.execute("UPDATE t SET score = 8, active = false WHERE score = 7 AND active = true;")=="UPDATE 2","commit update");
        check(b.execute(query)==old,"old index snapshot");b.execute("ROLLBACK;");
        check(a.execute("DELETE FROM t WHERE active = false AND score >= 8;")=="DELETE 2","indexed delete");
        a.execute("INSERT INTO t VALUES (1, 9, true, 'reinsert');");
        check(a.execute("SELECT id FROM t WHERE active = true;")=="id\n1\n(1 rows)","reinsert index");
        // Create index after own changes, then modify the indexed row in same tx.
        a.execute("BEGIN;");a.execute("CREATE TABLE z (id INTEGER PRIMARY KEY, v INTEGER);");
        a.execute("INSERT INTO z VALUES (1, 2);");a.execute("CREATE INDEX z_v ON z (v);");
        a.execute("UPDATE z SET v = 3 WHERE id = 1;");a.execute("COMMIT;");
        check(a.execute("SELECT id FROM z WHERE v = 3;")=="id\n1\n(1 rows)","own DDL and DML");
        // DDL started before a delete must also fail, even though row is absent.
        a.execute("CREATE TABLE q (id INTEGER PRIMARY KEY, v INTEGER);");
        a.execute("INSERT INTO q VALUES (1, 1);");a.execute("BEGIN;");a.execute("CREATE INDEX q_v ON q (v);");
        b.execute("DELETE FROM q WHERE id = 1;");fails([&]{a.execute("COMMIT;");});
        a.execute("CREATE INDEX q_v ON q (v);");
        check(a.execute("SELECT * FROM q WHERE v = 1;")=="id\tv\n(0 rows)","empty index");
    }
    {
        Engine e(d.path,config());Session s(e);
        check(s.execute("SELECT id FROM t WHERE score = 7;")=="id\n2\n(1 rows)","recovered index");
        check(s.execute("SELECT id FROM t WHERE score = 9;")=="id\n1\n(1 rows)","recovered reinsert");
        check(s.execute("SELECT id FROM t WHERE active IS NULL;")=="id\n3\n(1 rows)","recovered null index");
        check(s.execute("SELECT id FROM z WHERE v = 2;")=="id\n(0 rows)","recovered removed index");
        check(s.execute("SELECT id FROM z WHERE v = 3;")=="id\n1\n(1 rows)","recovered own DDL");
    }
}
void queries(){
    Temp d;
    {
        Engine e(d.path,config({8,50,8}));Session a(e),b(e);
        a.execute("CREATE TABLE sales (id BIGINT PRIMARY KEY, bucket INTEGER, amount BIGINT, note TEXT);");
        a.execute("BEGIN;");
        a.execute("INSERT INTO sales VALUES (1, 1, 10, 'a');");
        a.execute("INSERT INTO sales VALUES (2, 1, 30, 'b');");
        a.execute("INSERT INTO sales VALUES (3, 2, NULL, 'c');");
        a.execute("INSERT INTO sales VALUES (4, NULL, -5, 'd');");
        a.execute("INSERT INTO sales VALUES (5, 2, 11, 'e');");
        a.execute("INSERT INTO sales VALUES (6, 2, 10, 'f');");
        a.execute("COMMIT;");
        auto grouped="SELECT bucket, COUNT(*) AS n, COUNT(amount) AS known, SUM(amount) AS total, AVG(amount) AS mean, MIN(amount) AS lo, MAX(amount) AS hi FROM sales GROUP BY bucket ORDER BY bucket ASC NULLS LAST;";
        auto expected=std::string("bucket\tn\tknown\ttotal\tmean\tlo\thi\n1\t2\t2\t40\t20.000000\t10\t30\n2\t3\t2\t21\t10.500000\t10\t11\nNULL\t1\t1\t-5\t-5.000000\t-5\t-5\n(3 rows)");
        check(a.execute(grouped)==expected,"grouped numeric aggregates");
        check(a.execute("SELECT COUNT(*), COUNT(amount), SUM(amount), AVG(amount), MIN(amount), MAX(amount) FROM sales WHERE id = 999;")=="count\tcount\tsum\tavg\tmin\tmax\n0\t0\tNULL\tNULL\tNULL\tNULL\n(1 rows)","empty aggregate");
        check(a.execute("SELECT bucket, COUNT(*) FROM sales WHERE id = 999 GROUP BY bucket;")=="bucket\tcount\n(0 rows)","empty groups");
        check(a.execute("SELECT id, amount FROM sales ORDER BY amount DESC NULLS LAST, id DESC LIMIT 3 OFFSET 1;")=="id\tamount\n5\t11\n6\t10\n1\t10\n(3 rows)","sort and page");
        check(a.execute("SELECT id, bucket FROM sales ORDER BY bucket DESC LIMIT 1;")=="id\tbucket\n4\tNULL\n(1 rows)","default DESC nulls first");
        check(a.execute("SELECT id FROM sales LIMIT 0;")=="id\n(0 rows)","zero limit");
        check(a.execute("SELECT id FROM sales OFFSET 100;")=="id\n(0 rows)","large offset");
        check(a.execute("SELECT MIN(note), MAX(note) FROM sales;")=="min\tmax\n'a'\t'f'\n(1 rows)","text extrema");
        check(a.execute("SELECT bucket, AVG(amount) AS m FROM sales GROUP BY bucket ORDER BY m DESC NULLS LAST;")=="bucket\tm\n1\t20.000000\n2\t10.500000\nNULL\t-5.000000\n(3 rows)","rational sort");
        fails([&]{a.execute("SELECT id, SUM(amount) FROM sales;");});
        fails([&]{a.execute("SELECT SUM(note) FROM sales;");});
        fails([&]{a.execute("SELECT id FROM sales LIMIT -1;");});
        fails([&]{a.execute("SELECT id FROM sales ORDER BY amount;");});
        fails([&]{a.execute("SELECT id AS x, bucket AS x FROM sales ORDER BY x;");});
        auto query="SELECT COUNT(*), SUM(amount) FROM sales WHERE bucket = 2;";
        auto before=a.execute(query);
        auto full=a.execute("EXPLAIN ANALYZE SELECT COUNT(*), SUM(amount) FROM sales WHERE bucket = 2;");
        check(full.find("Full Scan\nAggregate\nrows_visited=6\nindex_entries=0\nrows_matched=3")!=std::string::npos,"full metrics");
        a.execute("CREATE INDEX sales_bucket ON sales (bucket);");
        check(a.execute(query)==before,"index aggregate equality");
        auto indexed=a.execute("EXPLAIN ANALYZE SELECT COUNT(*), SUM(amount) FROM sales WHERE bucket = 2;");
        check(indexed.find("Index Scan using sales_bucket\nAggregate\nrows_visited=3\nindex_entries=3\nrows_matched=3\nrows_before_limit=1\nrows_returned=1")!=std::string::npos,"index metrics");
        b.execute("BEGIN;");a.execute("UPDATE sales SET amount = 100 WHERE id = 5;");
        check(b.execute(grouped)==expected,"aggregate old snapshot");b.execute("ROLLBACK;");
        a.execute("BEGIN;");a.execute("UPDATE sales SET amount = -100 WHERE id = 5;");
        check(a.execute(query)=="count\tsum\n3\t-90\n(1 rows)","aggregate local writes");a.execute("ROLLBACK;");
        a.execute("CREATE TABLE wide (id BIGINT PRIMARY KEY, n BIGINT);");
        a.execute("INSERT INTO wide VALUES (1, 9223372036854775807);");
        a.execute("INSERT INTO wide VALUES (2, 9223372036854775807);");
        check(a.execute("SELECT SUM(n), AVG(n) FROM wide;")=="sum\tavg\n18446744073709551614\t9223372036854775807.000000\n(1 rows)","wide exact sum");
        a.execute("INSERT INTO wide VALUES (3, -9223372036854775808);");
        check(a.execute("SELECT SUM(n), AVG(n) FROM wide;")=="sum\tavg\n9223372036854775806\t3074457345618258602.000000\n(1 rows)","wide mixed signs");
        a.execute("CREATE TABLE fraction (id INTEGER PRIMARY KEY, n INTEGER);");
        a.execute("INSERT INTO fraction VALUES (1, -1);");
        a.execute("INSERT INTO fraction VALUES (2, 0);");
        a.execute("INSERT INTO fraction VALUES (3, 0);");
        check(a.execute("SELECT AVG(n) FROM fraction;")=="avg\n-0.333333\n(1 rows)","negative rational display");
    }
    {Engine e(d.path,config());Session s(e);check(s.execute("SELECT COUNT(*), SUM(amount) FROM sales WHERE bucket = 2;")=="count\tsum\n3\t110\n(1 rows)","aggregate restart");}
}
void legacy_indexes(){
    Temp d;
    {
        Engine e(d.path,config());auto t=e.begin();
        Blob descriptor;
        for(unsigned char c:std::array<unsigned char,16>{2,2,2,'i','d',1,3,0,1,'v',1,0,3,'o','l','d'})descriptor+=static_cast<char>(c);
        auto row=[](Value id,Value v){Blob b(1,'\1');for(auto x:{id,v}){b+='\1';for(unsigned i=0;i<8;++i)b+=static_cast<char>(static_cast<std::uint64_t>(x)>>(8*i));}return b;};
        t.write_blob("c:legacy",descriptor);t.write_blob("n:old","legacy");
        t.write_blob("r:legacy:1",row(1,7));t.write_blob("x:old:i7:1",{});check(t.commit().ok,"legacy fixture");
    }
    {
        Engine e(d.path,config());Session s(e);
        check(s.execute("SELECT id FROM legacy WHERE v = 7;")=="id\n1\n(1 rows)","legacy index read");
        s.execute("CREATE INDEX fresh ON legacy (v);");
        s.execute("UPDATE legacy SET v = -3 WHERE id = 1;");
        auto t=e.begin();check(!t.read_blob("x:old:i7:1")&&t.read_blob("x:old:i-3:1").has_value(),"legacy maintenance");
        check(s.execute("SELECT id FROM legacy WHERE v < 0;")=="id\n1\n(1 rows)","new index on legacy table");
        t.rollback();s.execute("DROP INDEX old;");
        auto verify=e.begin();check(verify.scan_blob("x:old:").empty()&&!verify.read_blob("n:old"),"legacy drop");
    }
}
void ordered_indexes(){
    Temp d;
    {
        Engine e(d.path,config({8,50,8}));Session a(e),b(e);
        a.execute("CREATE TABLE nums (id BIGINT PRIMARY KEY, bucket INTEGER, n BIGINT, flag BOOLEAN);");
        a.execute("BEGIN;");
        a.execute("INSERT INTO nums VALUES (-9223372036854775808, 1, -9223372036854775808, true);");
        a.execute("INSERT INTO nums VALUES (9223372036854775807, 1, 9223372036854775807, true);");
        for(int i=-100;i<=100;++i)a.execute("INSERT INTO nums VALUES ("+std::to_string(i)+", "+std::to_string(i%3)+", "+std::to_string(i)+", "+(i%2?"true":"false")+");");
        a.execute("INSERT INTO nums VALUES (1000, 1, NULL, NULL);");
        a.execute("COMMIT;");
        std::vector<std::string> queries={
            "SELECT id, n FROM nums WHERE bucket = 1 AND n >= -30 AND n <= 30 ORDER BY n, id;",
            "SELECT id, n FROM nums WHERE bucket = 1 AND n > -30 AND n < 30 ORDER BY n DESC, id DESC LIMIT 5 OFFSET 2;",
            "SELECT id, n FROM nums WHERE bucket = 1 AND n >= -9223372036854775808 ORDER BY n, id LIMIT 2;",
            "SELECT id, n FROM nums WHERE bucket = 1 AND n <= 9223372036854775807 ORDER BY n DESC, id DESC LIMIT 2;",
            "SELECT id, n FROM nums WHERE bucket = 1 AND n > 9223372036854775807;",
            "SELECT id, n FROM nums WHERE bucket = 1 AND n < -9223372036854775808;",
            "SELECT id, n FROM nums WHERE bucket = 1 AND n IS NULL;",
            "SELECT id, n FROM nums WHERE bucket = 1 AND n IS NOT NULL;",
            "SELECT id, n FROM nums WHERE bucket = 1 AND n >= 20 AND n < 10;",
            "SELECT id, n FROM nums WHERE bucket = 1 AND n = 4 AND n = 7;",
            "SELECT id, n FROM nums WHERE bucket = 1 AND n = NULL ORDER BY n;",
            "SELECT id, n FROM nums WHERE bucket = 1 ORDER BY n DESC NULLS LAST, id DESC LIMIT 5;",
            "SELECT id, n FROM nums WHERE n >= 80 ORDER BY n, id;",
            "SELECT id, n FROM nums WHERE bucket = 1 ORDER BY n, id LIMIT 0;",
            "SELECT id, n FROM nums WHERE bucket = 1 AND flag = true ORDER BY n, id LIMIT 3 OFFSET 2;",
            "SELECT bucket, COUNT(*), SUM(n) FROM nums WHERE bucket = 1 GROUP BY bucket;"
        };
        std::vector<std::string> expected;for(const auto& q:queries)expected.push_back(a.execute(q));
        a.execute("CREATE INDEX bucket_n ON nums (bucket, n);");
        a.execute("CREATE INDEX num_n ON nums (n);");
        for(std::size_t i=0;i<queries.size();++i)check(a.execute(queries[i])==expected[i],"ordered index differential");
        check(a.execute("EXPLAIN SELECT id FROM nums WHERE bucket = 1 AND n >= 20;")=="Index Range Scan using bucket_n","composite range");
        auto stats=a.execute("EXPLAIN ANALYZE SELECT id, n FROM nums WHERE bucket = 1 ORDER BY n, id LIMIT 3 OFFSET 2;");
        check(stats.find("Index Order ASC")!=std::string::npos&&stats.find("rows_visited=5\nindex_entries=5\nrows_matched=5")!=std::string::npos&&stats.find("rows_returned=3")!=std::string::npos&&stats.find("limit_pushdown=true")!=std::string::npos,"bounded ascending scan");
        stats=a.execute("EXPLAIN ANALYZE SELECT id, n FROM nums WHERE bucket = 1 ORDER BY n DESC, id DESC LIMIT 2;");
        check(stats.find("Index Order DESC")!=std::string::npos&&stats.find("rows_visited=2")!=std::string::npos,"bounded descending scan");
        check(a.execute("EXPLAIN SELECT id,n FROM nums WHERE bucket = 1 ORDER BY n DESC NULLS LAST;").find("\nSort")!=std::string::npos,"incompatible null order fallback");
        b.execute("BEGIN;");auto old=b.execute(queries[0]);
        a.execute("BEGIN;");a.execute("UPDATE nums SET n = 25 WHERE id = 1;");a.execute("DELETE FROM nums WHERE id = 4;");
        a.execute("INSERT INTO nums VALUES (999, 1, 25, true);");
        auto own=a.execute("SELECT id,n FROM nums WHERE bucket = 1 AND n = 25 ORDER BY id;");
        check(own=="id\tn\n1\t25\n25\t25\n999\t25\n(3 rows)","local writes merge");
        a.execute("COMMIT;");check(b.execute(queries[0])==old,"ordered historical snapshot");b.execute("ROLLBACK;");
        fails([&]{a.execute("CREATE INDEX bad ON nums (bucket,bucket);");});
        fails([&]{a.execute("CREATE INDEX bad ON nums (id);");});
    }
    {
        Engine e(d.path,config());Session s(e);
        check(s.execute("SELECT id,n FROM nums WHERE bucket = 1 AND n = 25 ORDER BY id;")=="id\tn\n1\t25\n25\t25\n999\t25\n(3 rows)","ordered index restart");
        check(s.execute("SHOW INDEXES FROM nums;").find("bucket_n\tbucket,n")!=std::string::npos,"composite catalog");
    }
}
void joins(){
    Temp d;
    {
        Engine e(d.path,config({8,50,8}));Session a(e),b(e);
        a.execute("CREATE TABLE customers (id INTEGER PRIMARY KEY, region BIGINT, name TEXT);");
        a.execute("CREATE TABLE orders (id BIGINT PRIMARY KEY, customer BIGINT, amount BIGINT);");
        a.execute("BEGIN;");
        a.execute("INSERT INTO customers VALUES (1, 7, 'a');");
        a.execute("INSERT INTO customers VALUES (2, 7, 'b');");
        a.execute("INSERT INTO customers VALUES (3, NULL, 'c');");
        a.execute("INSERT INTO customers VALUES (4, 9, 'd');");
        a.execute("INSERT INTO orders VALUES (10, 1, 100);");
        a.execute("INSERT INTO orders VALUES (11, 1, 200);");
        a.execute("INSERT INTO orders VALUES (12, 2, NULL);");
        a.execute("INSERT INTO orders VALUES (13, NULL, 400);");
        a.execute("INSERT INTO orders VALUES (14, 99, 500);");
        a.execute("COMMIT;");
        auto base=std::string("SELECT c.id AS cid, o.id AS oid, o.amount FROM customers AS c LEFT JOIN orders AS o ON c.id = o.customer");
        auto suffix=std::string(" ORDER BY cid, oid;");
        auto expected="cid\toid\tamount\n1\t10\t100\n1\t11\t200\n2\t12\tNULL\n3\tNULL\tNULL\n4\tNULL\tNULL\n(5 rows)";
        check(a.execute(base+" USING nested"+suffix)==expected,"nested outer");
        check(a.execute(base+" USING hash"+suffix)==expected,"hash outer");
        fails([&]{a.execute(base+" USING index"+suffix);});
        a.execute("CREATE INDEX order_customer ON orders (customer, amount);");
        check(a.execute(base+" USING index"+suffix)==expected&&a.execute(base+suffix)==expected,"indexed outer");
        auto aggregate=std::string("SELECT c.id AS cid, COUNT(*) AS n, COUNT(o.id) AS orders, SUM(o.amount) AS total FROM customers AS c LEFT JOIN orders AS o ON o.customer = c.id");
        auto aggsuffix=std::string(" GROUP BY c.id ORDER BY cid;");
        auto aggres="cid\tn\torders\ttotal\n1\t2\t2\t300\n2\t1\t1\tNULL\n3\t1\t0\tNULL\n4\t1\t0\tNULL\n(4 rows)";
        for(auto method:{"nested","hash","index"})check(a.execute(aggregate+" USING "+method+aggsuffix)==aggres,"join aggregate equivalence");
        auto inner=std::string("SELECT o.id AS oid, c.name FROM orders AS o INNER JOIN customers AS c ON o.customer = c.id");
        auto innerres="oid\tname\n10\t'a'\n11\t'a'\n12\t'b'\n(3 rows)";
        for(auto method:{"nested","hash","index"})check(a.execute(inner+" USING "+method+" ORDER BY oid;")==innerres,"inner PK join");
        check(a.execute(base+" WHERE o.id IS NULL"+suffix)=="cid\toid\tamount\n3\tNULL\tNULL\n4\tNULL\tNULL\n(2 rows)","outer postfilter");
        check(a.execute(base+" WHERE o.amount >= 150"+suffix)=="cid\toid\tamount\n1\t11\t200\n(1 rows)","outer where not ON");
        check(a.execute("SELECT COUNT(*) FROM customers AS c JOIN customers AS d ON c.region = d.region USING hash;")=="count\n5\n(1 rows)","self join duplicate and NULL");
        check(a.execute("SELECT COUNT(*) FROM customers AS c JOIN customers AS d ON c.name = d.name USING hash;")=="count\n4\n(1 rows)","text hash");
        fails([&]{a.execute("SELECT id FROM customers AS c JOIN orders AS o ON c.id = o.customer;");});
        fails([&]{a.execute("SELECT c.id FROM customers AS c JOIN orders AS o ON c.id = c.region;");});
        fails([&]{a.execute("SELECT c.id FROM customers AS c JOIN orders AS o ON c.name = o.customer;");});
        check(a.execute("SELECT customers.id FROM customers WHERE customers.id = 1;")=="id\n1\n(1 rows)","qualified single table");
        auto nested=a.execute("EXPLAIN ANALYZE "+base+" USING nested"+suffix);
        check(nested.find("Nested Loop Left Join")==0&&nested.find("join_comparisons=20")!=std::string::npos,"nested counts");
        auto hash=a.execute("EXPLAIN ANALYZE "+base+" USING hash"+suffix);
        check(hash.find("Hash Left Join")==0&&hash.find("join_probes=4")!=std::string::npos,"hash counts");
        auto indexed=a.execute("EXPLAIN ANALYZE "+base+" USING index"+suffix);
        check(indexed.find("Index Nested Loop Left Join")==0&&indexed.find("right_rows_visited=3")!=std::string::npos,"index counts");
        b.execute("BEGIN;");a.execute("INSERT INTO orders VALUES (15, 3, 900);");
        check(b.execute(base+suffix)==expected,"join old snapshot");b.execute("ROLLBACK;");
        a.execute("BEGIN;");a.execute("DELETE FROM orders WHERE id = 15;");
        check(a.execute(base+suffix)==expected,"join local deletion");a.execute("ROLLBACK;");
        a.execute("CREATE TABLE empty (id INTEGER PRIMARY KEY);");
        check(a.execute("SELECT COUNT(*) FROM customers AS c LEFT JOIN empty AS e ON c.id = e.id;")=="count\n4\n(1 rows)","empty right");
    }
    {
        Engine e(d.path,config());Session s(e);
        check(s.execute("SELECT COUNT(*) FROM orders AS o JOIN customers AS c ON o.customer = c.id;")=="count\n4\n(1 rows)","join restart");
    }
}
void shard_ranges(){
    Temp d;
    std::vector<std::string> keys;
    for(int i=0;i<128;++i)keys.push_back("p:"+std::to_string(1000+i));
    {
        Engine e(d.path,config({8,0,8}));
        {auto tx=e.begin();for(auto& k:keys)tx.write_blob(k,k);check(tx.commit().ok,"range fixture");}
        auto old=e.begin();
        auto writer=e.begin();writer.erase(keys[0]);writer.erase(keys[1]);writer.erase(keys.back());writer.write_blob("p:0999","new");writer.write_blob(keys[2],"changed");
        auto a=writer.range_blob("p:","q:",false,3),b=writer.range_blob("p:","q:",true,3);
        check(a==std::vector<std::pair<std::string,Blob>>{{"p:0999","new"},{keys[2],"changed"},{keys[3],keys[3]}},"range overlay asc");
        check(b==std::vector<std::pair<std::string,Blob>>{{keys[126],keys[126]},{keys[125],keys[125]},{keys[124],keys[124]}},"range overlay desc");
        check(writer.commit().ok,"range changes");
        check(old.range_blob("p:","q:",false,1).front().first==keys.front()&&old.range_blob("p:","q:",true,1).front().first==keys.back(),"old cross-shard range");
        old.watch_prefix("p:");old.write("guarded",1);check(!old.commit().ok,"prefix conflict across shards");
    }
    // Same WAL format: reopen with a different in-memory shard count.
    {auto o=config();o.shards=test_shards==1?8:1;o.split_keys.clear();Engine e(d.path,o);auto t=e.begin();check(t.read_blob("p:0999")=="new"&&!t.read_blob(keys[0])&&t.read_blob(keys[2])=="changed"&&t.scan_blob("p:").size()==126,"repartition recovery");}
}
void differential_ranges(){
    Temp d;
    Engine e(d.path,config({8,0,16}));
    BlobWrites initial;
    for(unsigned i=0;i<256;++i){
        std::string k="b:"+std::to_string(1000+i);
        if(i%7==0)k.push_back('\0');
        if(i%11==0)k.push_back(static_cast<char>(255));
        initial[k]=i%5==0?Blob{}:Blob(i%32+1,static_cast<char>(i));
    }
    {auto t=e.begin();t.apply_blob(initial);check(t.commit().ok,"range fixture");}
    auto old=e.begin();
    BlobWrites current=initial;
    {auto t=e.begin();unsigned i=0;for(auto& [k,v]:initial){if(i%3==0){t.erase(k);current.erase(k);}else if(i%3==1){t.write_blob(k,"updated");current[k]="updated";}++i;}
     t.write_blob("b:0999","new");current["b:0999"]="new";check(t.commit().ok,"range update");}
    auto now=e.begin();
    unsigned i=0;for(auto& [k,v]:initial){if(i%13==0){now.erase(k);current.erase(k);}else if(i%13==1){now.write_blob(k,"private");current[k]="private";}++i;}
    now.write_blob("b:2000","private insert");current["b:2000"]="private insert";
    std::mt19937 rng(914);
    for(unsigned j=0;j<320;++j){
        std::string lower="b:"+std::to_string(980+rng()%300),upper="b:"+std::to_string(980+rng()%300);
        if(j%4==0){lower="";upper="z";}
        if(j%7==0)std::swap(lower,upper);
        for(auto rev:{false,true})for(std::size_t limit:{0,1,3,16,128,1000}){
            auto expected=[&](const BlobWrites& model){std::vector<std::pair<std::string,Blob>> result;for(auto& [k,v]:model)if(k>=lower&&k<upper&&v)result.emplace_back(k,*v);if(rev)std::reverse(result.begin(),result.end());if(result.size()>limit)result.resize(limit);return result;};
            check(old.range_blob(lower,upper,rev,limit)==expected(initial),"old differential range");
            check(now.range_blob(lower,upper,rev,limit)==expected(current),"private differential range");
        }
    }
    now.rollback();old.rollback();
}
void partition_and_gc(){
    Temp d;
    Options o{8,0,8,4};o.range_merge=RangeMerge::paged;o.range_page=1;
    o.split_keys={"b",std::string("b\xff",2),std::string("\xff",1)};
    o.dirty_gc=true;o.gc_budget=1;o.short_publish=true;o.split_snapshots=true;o.short_writer=true;o.targeted_ack=true;
    {
        auto invalid=o;invalid.split_keys={"b","a","c"};fails([&]{Engine e(d.path,invalid);});
        invalid=o;invalid.split_keys.pop_back();fails([&]{Engine e(d.path,invalid);});
        invalid=o;invalid.dirty_gc=false;fails([&]{Engine e(d.path,invalid);});
    }
    {
        Engine e(d.path,o);
        std::string ff(1,static_cast<char>(255)),bff="b"+ff;
        BlobWrites initial={{"a","0"},{"b","1"},{"ba","2"},{bff,"3"},{bff+ff,"4"},{ff,"5"},{ff+"x","6"}};
        {auto t=e.begin();t.apply_blob(initial);check(t.commit().ok,"split boundaries fixture");}
        auto old=e.begin();
        auto guarded=e.begin();guarded.watch_prefix(bff);guarded.write_blob("a","guard");
        {auto t=e.begin();t.erase(bff);t.write_blob(bff+"q","new");check(t.commit().ok,"split prefix mutation");}
        check(!guarded.commit().ok,"split prefix phantom");
        for(int i=0;i<12;++i){auto t=e.begin();t.write_blob("b",std::to_string(i));t.erase("ba");check(t.commit().ok,"pinned GC writes");}
        check(old.scan_blob("")==initial,"dirty GC preserves entire pinned snapshot");
        check(old.scan_blob(ff).size()==2&&old.scan_blob(bff).size()==2,"unsigned byte prefix pruning");
        check(old.range_blob("b",bff,false,10)==std::vector<std::pair<std::string,Blob>>{{"b","1"},{"ba","2"}},"exclusive split upper");
        check(old.range_blob(bff,ff,true,10)==std::vector<std::pair<std::string,Blob>>{{bff+ff,"4"},{bff,"3"}},"inclusive split lower");
        old.rollback();
        for(int i=0;i<24;++i){auto t=e.begin();t.write_blob("a",std::to_string(i));check(t.commit().ok,"GC progress");}
        auto m=e.diagnostics();check(m.gc_visits>0&&m.gc_removed>=12,"dirty GC diagnostics");
        auto t=e.begin();check(!t.read_blob("ba")&&!t.read_blob(bff)&&t.read_blob(bff+"q")=="new","tombstone GC latest");
    }
    {auto p=o;p.split_keys.clear();p.shards=8;Engine e(d.path,p);auto t=e.begin();check(t.read_blob("a")=="23"&&t.read_blob("b")=="11"&&!t.read_blob("ba"),"partition to hash recovery");}
}
void idle_gc_and_profile(){
    Temp d;Options o{16,0,0,4};o.dirty_gc=true;o.gc_budget=2;o.idle_gc_ms=5;o.profile_commits=true;
    Engine e(d.path,o);
    {auto t=e.begin();t.write("a",0);check(t.commit().ok,"idle gc seed");}
    auto old=e.begin();
    for(int i=1;i<=16;++i){auto t=e.begin();t.write("a",i);check(t.commit().ok,"idle gc update");}
    auto wait=[&](auto condition){auto deadline=std::chrono::steady_clock::now()+std::chrono::seconds(5);while(!condition()){check(std::chrono::steady_clock::now()<deadline,"idle GC timeout");std::this_thread::sleep_for(std::chrono::milliseconds(2));}};
    wait([&]{return e.diagnostics().gc_pending>0;});
    check(old.read("a")==0,"idle GC pinned history");
    old.rollback();
    wait([&]{return e.diagnostics().gc_pending==0&&e.diagnostics().gc_removed>=16;});
    auto m=e.commit_profile();check(m.accepted==17&&m.requests==17&&m.batches==17&&m.sync_ns>0,"profile accounting");
    auto t=e.begin();check(t.read("a")==16,"idle GC latest");
}
void prepared_plans(){
    for(bool enabled:{false,true}){
        Temp d;Engine e(d.path,config());Session a(e,enabled),b(e);
        a.execute("CREATE TABLE pp (id INTEGER PRIMARY KEY, n BIGINT NOT NULL, flag BOOLEAN, note TEXT)");
        auto insert=a.prepare_wire("INSERT INTO pp (n,id,flag,note) VALUES ($2,$1,$3,$4), (7,$5,false,'fixed')");
        auto point=a.prepare_wire("SELECT p.note AS label, p.flag, p.n, p.id FROM pp AS p WHERE p.id=$1");
        auto update=a.prepare_wire("UPDATE pp SET n=$1, flag=$2, note=$3 WHERE id=$4");
        auto erase=a.prepare_wire("DELETE FROM pp WHERE id=$1");
        check(insert.plan&&point.plan&&update.plan&&erase.plan,"compiled prepared subset");
        auto limit=a.prepare_wire("SELECT id FROM pp WHERE id=$1 OFFSET $2");
        auto aggregate=a.prepare_wire("SELECT count(*) FROM pp WHERE id=$1");
        auto extra=a.prepare_wire("UPDATE pp SET n=$1 WHERE id=$2 AND flag=true");
        check(!limit.plan&&!aggregate.plan&&!extra.plan,"generic prepared subset");
        auto r=a.execute_prepared(insert,{"1","9","true","x' y","2"});
        check(r.tag=="INSERT 0 2","compiled batch insert tag");
        check(a.execute_prepared(point,{"1"}).rows==std::vector<WireValues>{{"x' y","t","9","1"}},"compiled typed projection");
        check(a.execute_prepared(point,{std::nullopt}).rows.empty(),"NULL key comparison");
        check(a.execute_prepared(point,{"99"}).tag=="SELECT 0","missing key");
        check(a.execute_prepared(limit,{"1","1"}).rows.empty(),"offset fallback");
        fails([&]{a.execute_prepared(point,{"2147483648"});});
        fails([&]{a.execute_prepared(update,{std::nullopt,"f","bad","999"});});
        fails([&]{a.execute_prepared(update,{"2","maybe","bad","999"});});
        fails([&]{a.execute_prepared(insert,{"3","9","t","x","2"});});
        check(a.execute_prepared(point,{"3"}).rows.empty(),"failed batch atomic");
        // Pinned snapshot can use the original descriptor. The stale writer
        // must still fail its catalog guard at commit after concurrent DDL.
        a.execute("BEGIN");b.execute("CREATE INDEX pp_n ON pp (n)");
        check(a.execute_prepared(point,{"1"}).rows[0][2]=="9","old descriptor in pinned snapshot");
        check(a.execute_prepared(update,{"12","false","old","1"}).tag=="UPDATE 1","pinned update");
        fails([&]{a.execute("COMMIT");});
        // New snapshot: fallback must maintain the newly installed index.
        check(a.execute_prepared(update,{"12","false",std::nullopt,"1"}).tag=="UPDATE 1","schema fallback update");
        check(a.execute_wire("SELECT id FROM pp WHERE n=12").rows==std::vector<WireValues>{{"1"}},"fallback updates new index");
        check(a.execute_prepared(point,{"1"}).rows==std::vector<WireValues>{{std::nullopt,"f","12","1"}},"fallback typed result");
        check(a.execute_prepared(erase,{"2"}).tag=="DELETE 1","fallback erase");
        check(a.execute_wire("SELECT id FROM pp WHERE n=7").rows.empty(),"fallback removes index");
        a.execute("BEGIN");a.execute("DROP INDEX pp_n");
        check(a.execute_prepared(update,{"15","t","own ddl","1"}).tag=="UPDATE 1","own DDL descriptor");
        a.execute("ROLLBACK");
        check(a.execute_prepared(point,{"1"}).rows[0][2]=="12","DDL and data rollback");
        b.execute("DROP TABLE pp");
        fails([&]{a.execute_prepared(point,{"1"});});
        b.execute("CREATE TABLE pp (id INTEGER PRIMARY KEY,n BIGINT NOT NULL,flag BOOLEAN,note TEXT)");
        check(a.execute_prepared(point,{"1"}).rows.empty(),"same descriptor recreated table");
        check(a.execute_prepared(insert,{"1","8","t","new","2"}).tag=="INSERT 0 2","recreated insert");
        b.execute("DROP TABLE pp");
        b.execute("CREATE TABLE pp (id INTEGER PRIMARY KEY,n TEXT NOT NULL,flag BOOLEAN,note TEXT)");
        fails([&]{a.execute_prepared(point,{"1"});}); // changed result type
        fails([&]{a.execute_prepared(update,{"12","f","new","1"});}); // changed parameter type
    }
}
void concurrent(){
    Temp d;std::vector<std::vector<unsigned>> totals(4,std::vector<unsigned>(16));
    {
        Engine e(d.path,config({8,50,32}));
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
        do{auto tx=e.begin();auto before=tx.scan("k:");std::this_thread::yield();check(tx.scan("k:")==before,"repeatable range scan");auto a=tx.range_blob("k:","l:",false,8);std::this_thread::yield();check(tx.range_blob("k:","l:",false,8)==a,"repeatable ordered range");}while(finished.load()!=4);
        for(auto& t:writers)t.join();
        auto tx=e.begin();for(unsigned k=0;k<16;++k){unsigned sum=0;for(auto& t:totals)sum+=t[k];check(tx.read("k:"+std::to_string(k)).value_or(0)==sum,"committed deltas");}
    }
    {Engine e(d.path,config());auto tx=e.begin();for(unsigned k=0;k<16;++k){unsigned sum=0;for(auto& t:totals)sum+=t[k];check(tx.read("k:"+std::to_string(k)).value_or(0)==sum,"concurrent replay");}}
}
}
int main(int argc,char** argv){try{if(argc>=2)test_shards=std::stoull(argv[1]);if(argc>=3){std::string mode=argv[2];if(mode=="heap")test_merge=RangeMerge::heap;else if(mode=="paged")test_merge=RangeMerge::paged;else if(mode=="concat"){test_merge=RangeMerge::concat;partitioned=true;optimized=true;}else if(mode=="concat-hash")test_merge=RangeMerge::concat;else if(mode=="optimized"||mode=="partitioned"){test_merge=RangeMerge::paged;optimized=true;partitioned=mode=="partitioned";}}dynamic_keys();sql();batch_and_drop();typed();indexes();queries();legacy_indexes();ordered_indexes();joins();shard_ranges();differential_ranges();partition_and_gc();idle_gc_and_profile();prepared_plans();concurrent();std::cout<<"PASS dynamic keys, tombstones, pinned scans, rollback, catalog, SQL PK, typed schema constraints, binary values, transactional secondary indexes and DDL guards, grouping, aggregate bounds, sorting, ordered composite indexes and scan metrics, prepared plans/fallback, concurrent overlapping writes and recovery\n";return 0;}catch(const std::exception& e){std::cerr<<e.what()<<'\n';return 1;}}
