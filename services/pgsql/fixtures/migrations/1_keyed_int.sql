-- 仅隔离测试库；由部署迁移身份原子执行，服务运行身份无 DDL。
CREATE SCHEMA p2_fixture;
CREATE TABLE p2_fixture.keyed_int (
    key text PRIMARY KEY CHECK (key = 'p2-int-1'),
    value integer NOT NULL,
    version bigint NOT NULL CHECK (version >= 0)
);
INSERT INTO p2_fixture.keyed_int (key, value, version) VALUES ('p2-int-1', 0, 0);
