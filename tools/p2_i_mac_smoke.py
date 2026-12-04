"""经同版审核后才运行的 P2/S3 I Mac 回环见证；不属于正式门。"""
import argparse
from contextlib import ExitStack, contextmanager
import datetime
from hashlib import sha384
import http.client
import json
import os
from pathlib import Path
import re
import secrets
import select
import signal
import socket
import ssl
import stat
import struct
import subprocess
import sys
import tempfile
import time

from api_entry_smoke import NODE, PG_EDGE, PG_SLOTS, READ_EDGE, WRITE_EDGE, packets, publication, sha

ROOT = Path(__file__).resolve().parents[1]
PG_BIN = Path("/opt/homebrew/Cellar/postgresql@18/18.6/bin")
OPENSSL = Path("/opt/homebrew/bin/openssl")
API_DNS, PG_DNS = "api.p2-i.invalid", "pg.p2-i.invalid"
PG_WRONG_DNS = "wrong.pg.p2-i.invalid"
LOOPBACK = "127.0.0.1"
API_SLOTS = ("a-app", "a-third", "a-admin")
DB, OWNER, MIGRATION, RUNTIME = "p2_i", "p2_i_owner", "p2_i_migrator", "p2_i_runtime"
KEY_TABLE = "p2_fixture.keyed_int"
KEY_QUERY = f"SELECT value || '/' || version FROM {KEY_TABLE} WHERE key = 'p2-int-1';"
MIGRATIONS = ROOT / "services/pgsql/fixtures/migrations"
LIBS = ("ace_fixture_bootstrap", "ace_fixture_player", "ace_service_api", "ace_service_pgsql")
SHORT_MS = 1000
WAIT = 8


class Rejected(Exception):
    """消息仅为固定阶段名，不带子进程输出。"""


def check(ok, stage):
    if not ok:
        raise Rejected(stage)


def emit(case, **facts):
    print(json.dumps({"case": case, **facts}, sort_keys=True), flush=True)


@contextmanager
def cleanup(stage):
    # 若收尾也失败，另记固定阶段名，保留进入 finally 前的首个失败。
    unwinding = sys.exc_info()[0] is not None
    try:
        yield
    except (Rejected, OSError, subprocess.SubprocessError):
        if not unwinding:
            raise
        print("Mac I cleanup rejected: " + stage, file=sys.stderr, flush=True)


def private_dir(path):
    path = path.absolute()
    st = path.lstat()
    check(path == path.resolve() and stat.S_ISDIR(st.st_mode) and st.st_uid == os.geteuid()
          and stat.S_IMODE(st.st_mode) == 0o700, "protected-directory")
    return path


def instant_ns(match):
    # 仅同一 Mac / 锁定 Rust 的诊断格式。绝不作为运行期限或跨进程钟。
    sec, nsec = map(int, match.groups()[-2:])
    check(0 <= nsec < 1_000_000_000, "monotonic-witness-shape")
    return sec * 1_000_000_000 + nsec


AT = rb"at=Instant \{ tv_sec: (\d+), tv_nsec: (\d+) \}"


class Sandbox:
    def __init__(self, work, port):
        self.work, self.port = work, port
        self.data, self.sock = work / "pgdata", work / "sock"
        self.env = {"PATH": "/usr/bin:/bin", "HOME": str(work), "LC_ALL": "C", "TMPDIR": str(work)}

    def run(self, argv, *, data=None, capture=False, timeout=WAIT, ca_override=None):
        env = self.env if ca_override is None else {**self.env, "SSL_CERT_FILE": str(ca_override)}
        return subprocess.run(argv, input=data, stdin=subprocess.DEVNULL if data is None else None,
                              stdout=subprocess.PIPE if capture else subprocess.DEVNULL,
                              stderr=subprocess.PIPE if capture else subprocess.DEVNULL,
                              cwd=self.work, env=env, timeout=timeout)

    def openssl(self, *args, capture=False):
        result = self.run([OPENSSL, *args], capture=capture)
        check(result.returncode == 0, "test-TLS-material")
        return result.stdout

    def ca(self, name):
        crt, key = self.work / f"{name}.pem", self.work / f"{name}.key"
        self.openssl("req", "-x509", "-newkey", "ec", "-pkeyopt", "ec_paramgen_curve:P-256", "-noenc",
                     "-days", "2", "-subj", f"/CN={name}", "-addext", "basicConstraints=critical,CA:TRUE",
                     "-addext", "keyUsage=critical,keyCertSign,cRLSign", "-out", crt, "-keyout", key)
        return crt, key

    def leaf(self, name, ca, *, dns=None):
        crt, key = self.work / f"{name}.pem", self.work / f"{name}.key"
        eku = "serverAuth" if dns else "clientAuth"
        san = ["-addext", f"subjectAltName=DNS:{dns}"] if dns else []
        self.openssl("req", "-x509", "-newkey", "ec", "-pkeyopt", "ec_paramgen_curve:P-256", "-noenc",
                     "-days", "1", "-subj", f"/CN={name}", "-CA", ca[0], "-CAkey", ca[1],
                     "-addext", "basicConstraints=critical,CA:FALSE", "-addext", "keyUsage=critical,digitalSignature",
                     "-addext", f"extendedKeyUsage={eku}", *san, "-out", crt, "-keyout", key)
        hostname = ["-verify_hostname", dns] if dns else []
        self.openssl("verify", "-no-CApath", "-no-CAstore", "-CAfile", ca[0], "-purpose",
                     "sslserver" if dns else "sslclient", *hostname, crt)
        return crt, key

    def tls(self):
        trust = self.ca("p2-i-http-ca")
        server = self.leaf("p2-i-http", trust, dns=API_DNS)
        leaves = {slot: self.leaf(slot, trust) for slot in API_SLOTS}
        env = {"ACE_P2_I_HTTP_CA": trust[0].read_text(), "ACE_P2_I_SERVER_LEAF": server[0].read_text(),
               "ACE_P2_I_SERVER_KEY": server[1].read_text()}
        for slot, pair in leaves.items():
            dates = self.openssl("x509", "-in", pair[0], "-noout", "-startdate", "-enddate", "-dateopt", "iso_8601",
                                 capture=True).decode("ascii").splitlines()
            check(len(dates) == 2 and dates[0].startswith("notBefore=") and dates[1].startswith("notAfter="),
                  "test-TLS-window")
            begin, end = (int(datetime.datetime.fromisoformat(line.split("=", 1)[1].replace("Z", "+00:00")).timestamp())
                          for line in dates)
            prefix = "ACE_P2_I_" + slot[2:].upper()
            env[prefix + "_LEAF"], env[prefix + "_WINDOW"] = pair[0].read_text(), f"{begin}:{end}"
        return env, trust[0], leaves

    def sql_cmd(self, db):
        return [PG_BIN / "psql", "-X", "-Atqw", "-v", "ON_ERROR_STOP=1", "-h", self.sock,
                "-p", str(self.port), "-U", OWNER, "-d", db]

    def sql(self, statement, db=DB):
        result = self.run(self.sql_cmd(db), data=statement.encode(), capture=True)
        check(result.returncode == 0 and len(result.stdout) < 4096, "sandbox-sql")
        return result.stdout.strip().decode("ascii")

    def pg_control(self, *args):
        return self.run([PG_BIN / "pg_ctl", "-D", self.data, "-t", "5", "-w", *args], timeout=WAIT)

    @contextmanager
    def engine(self, server, migration_password, runtime_password):
        self.sock.mkdir(mode=0o700)
        check(len(os.fsencode(self.sock)) + len(f"/.s.PGSQL.{self.port}.lock") < 104, "private-socket-path")
        result = self.run([PG_BIN / "initdb", "-D", self.data, "-U", OWNER, "--auth-local=trust",
                           "--auth-host=scram-sha-256", "--no-locale", "-E", "UTF8", "--no-instructions"], timeout=30)
        check(result.returncode == 0, "owned-initdb")
        (self.data / "pg_hba.conf").write_text(f"local template1,{DB} {OWNER} trust\n"
                                               f"hostssl {DB} {MIGRATION},{RUNTIME} {LOOPBACK}/32 scram-sha-256\n")
        with (self.data / "postgresql.conf").open("a") as cfg:
            def text(path):
                return "'" + str(path).replace("\\", "\\\\").replace("'", "''") + "'"
            cfg.write(f"\nlisten_addresses = '{LOOPBACK}'\nport = {self.port}\n"
                      f"unix_socket_directories = {text(self.sock)}\nunix_socket_permissions = 0700\n"
                      f"ssl = on\nssl_cert_file = {text(server[0])}\nssl_key_file = {text(server[1])}\n"
                      "ssl_min_protocol_version = 'TLSv1.3'\npassword_encryption = 'scram-sha-256'\n"
                      "log_statement = 'none'\nlog_min_error_statement = 'panic'\nlog_error_verbosity = 'terse'\n"
                      "log_parameter_max_length = 0\nlog_parameter_max_length_on_error = 0\n")
        try:
            check(self.pg_control("-l", "/dev/null", "start").returncode == 0, "owned-pg-start")
            self.sql(f"CREATE ROLE {MIGRATION} LOGIN PASSWORD '{migration_password}';\n"
                     f"CREATE ROLE {RUNTIME} LOGIN PASSWORD '{runtime_password}';\n"
                     f"CREATE DATABASE {DB} OWNER {MIGRATION} TEMPLATE template0;\n"
                     f"REVOKE ALL ON DATABASE {DB} FROM PUBLIC;\nGRANT CONNECT ON DATABASE {DB} TO {RUNTIME};", "template1")
            yield
        finally:
            with cleanup("owned-pg-stop"):
                if (self.data / "postmaster.pid").exists():
                    check(self.pg_control("-m", "fast", "stop").returncode == 0, "owned-pg-stop")

    def pg_peer(self, ca, dns):
        # 只核这次自有 PG 当下呈现的 CA+SAN，不执行 PG StartupMessage、鉴权或 SQL。
        result = self.run([OPENSSL, "s_client", "-starttls", "postgres", "-connect", f"{LOOPBACK}:{self.port}",
                           "-servername", dns, "-verify_hostname", dns, "-verify_return_error", "-CAfile", ca,
                           "-no-CApath", "-no-CAstore", "-tls1_3", "-brief"], capture=True)
        check(result.returncode == 0, "owned-pg-sni-material")

    def migrate(self, binary, ca, password, foreign_ca, initial_leaf, correct_leaf):
        source, = MIGRATIONS.glob("1_*.sql")
        expected = "1:" + sha384(source.read_bytes()).hexdigest()

        def run(directory, root=ca):
            # 只这一个子进程有 SSL_CERT_FILE；独立白名单没有 SSL_CERT_DIR、外来 PG 或全局默认根。
            return self.run([binary, str(self.port), root, directory], data=password.encode("ascii"),
                            capture=True, ca_override=root)

        def empty():
            return self.sql(f"SELECT to_regclass('public._sqlx_migrations') IS NULL "
                            f"AND to_regclass('{KEY_TABLE}') IS NULL;") == "t"

        def rejected(root, stage):
            check(empty(), stage)
            result = run(MIGRATIONS, root)
            check(result.returncode == 1 and result.stderr == b"migrator: verified connection rejected\n" and empty(), stage)

        # 先在同一空库验错误 SAN。随后只 reload 本案 PG 的证书，核真实正确 SAN 后独立验错误 CA。
        self.pg_peer(ca, PG_WRONG_DNS)
        rejected(ca, "migrator-wrong-san")
        config_time = "SELECT pg_conf_load_time();"
        before_reload = self.sql(config_time)
        for used, correct in zip(initial_leaf, correct_leaf):
            used.write_bytes(correct.read_bytes())
        check(self.pg_control("reload").returncode == 0, "owned-pg-tls-reload")
        reload_deadline = time.monotonic() + WAIT
        while self.sql(config_time) == before_reload:
            check(time.monotonic() < reload_deadline, "owned-pg-tls-reload-observed")
        self.pg_peer(ca, PG_DNS)
        rejected(foreign_ca, "migrator-wrong-ca")
        emit("migration-tls-negative", wrong_ca=True, wrong_san=True, migration_started=False)

        def history():
            return self.sql("SELECT version || ':' || encode(checksum, 'hex') FROM _sqlx_migrations WHERE success;")

        check(run(MIGRATIONS).returncode == 0 and history() == expected and self.sql(KEY_QUERY) == "0/0", "migrate-first")
        check(run(MIGRATIONS).returncode == 0 and history() == expected and self.sql(KEY_QUERY) == "0/0", "migrate-rerun")
        drift = self.work / "drift"
        drift.mkdir()
        (drift / source.name).write_bytes(source.read_bytes() + b"\n-- same version, different checksum\n")
        refused = run(drift)
        check(refused.returncode == 3 and refused.stderr == b"migrator: version 1 checksum mismatch\n"
              and history() == expected and self.sql(KEY_QUERY) == "0/0", "migrate-drift")
        self.sql(f"GRANT USAGE ON SCHEMA p2_fixture TO {RUNTIME};\n"
                 f"GRANT SELECT, UPDATE(value, version) ON {KEY_TABLE} TO {RUNTIME};")
        allowed = self.sql(f"SELECT has_database_privilege('{RUNTIME}', '{DB}', 'CREATE,TEMP') OR "
                           f"has_schema_privilege('{RUNTIME}', 'p2_fixture', 'CREATE') OR "
                           f"has_schema_privilege('{RUNTIME}', 'public', 'CREATE');")
        check(allowed == "f", "runtime-no-ddl")
        emit("migration", checks=["applied", "same-version-rerun", "version-1-checksum-refused"], history=expected)

    @contextmanager
    def lock(self, statement):
        # 只在本次私有 Unix socket 上的控制会话；握手回报自身真实 PID。
        control = subprocess.Popen(self.sql_cmd(DB), stdin=subprocess.PIPE, stdout=subprocess.PIPE,
                                   stderr=subprocess.DEVNULL, cwd=self.work, env=self.env)
        try:
            control.stdin.write(f"BEGIN;\n{statement}\nSELECT pg_backend_pid();\n".encode())
            control.stdin.flush()
            check(select.select([control.stdout], [], [], WAIT)[0], "pg-lock-ready")
            pid = int(control.stdout.readline())
            yield pid
        finally:
            with cleanup("pg-lock-release"):
                try:
                    control.communicate(input=b"COMMIT;\n", timeout=WAIT)
                except subprocess.TimeoutExpired:
                    control.kill()  # 只收本函数创建的私有 socket 控制进程。
                    control.wait(timeout=WAIT)
                    raise Rejected("pg-lock-release") from None
                check(control.returncode == 0, "pg-lock-release")

    def session_filter(self):
        return (f"FROM pg_stat_activity a JOIN pg_stat_ssl s USING (pid) WHERE a.datname = '{DB}' "
                f"AND a.usename = '{RUNTIME}' AND a.client_addr = '{LOOPBACK}' AND s.ssl AND s.version = 'TLSv1.3'")

    def backend(self):
        result = self.sql("SELECT a.pid " + self.session_filter() + ";")
        check(result.isascii() and result.isdecimal(), "one-owned-runtime-tls-backend")
        return int(result)

    def blocked(self, pid, blocker, predicate):
        # 取真实 DB 等待态，不按睡眠猜首发或 COMMIT。查询只限定本次 TLS 会话和控制者。
        end = time.monotonic() + 1
        stmt = ("SELECT count(*) " + self.session_filter() + f" AND a.pid = {pid} AND a.state = 'active' "
                f"AND {blocker} = ANY(pg_blocking_pids(a.pid)) AND ({predicate});")
        while time.monotonic() < end:
            if self.sql(stmt) == "1":
                return
        raise Rejected("owned-backend-did-not-reach-witness")


def manifest(pg_port, pg_ca):
    text = '''revision = 1
node = 21001
sequence_block = 256
libraries = ["ace_fixture_bootstrap", "ace_fixture_player", "ace_service_api", "ace_service_pgsql"]
bootstrap = "ace_fixture_bootstrap"
[budgets]
# 沿用原四槽的宿主预算，仅为原受管流明确切出网络额度。
instances = 16
workers = 2
mailbox_entries = 256
task_slots = 64
control_slots = 64
polls_per_turn = 32
payload_bytes = 16777216
timeout_ms = 30000
net_listeners = 5
net_connections = 6
[shutdown]
first = ["a-app", "a-third", "a-admin"]
cancel_after_ms = 4000
timeout_ms = 5000
stdin_stop = false
'''
    for slot, name in enumerate(API_SLOTS, 1):
        text += f'\n[{name}]\nimplementation = "api"\nmode = "{name}"\n'
        if name != "a-admin":
            text += 'grants = { player_entry = true }\n'
        text += (f'streams = [{{ slot = {slot}, direction = "listen", address = "{LOOPBACK}:0", connections = 1 }}]\n'
                 f'mac_mtls = {{ listen_slot = {slot}, limit_ms = {SHORT_MS if name == "a-admin" else 5000} }}\n')
    return text + f'''
[a-kv]
implementation = "example.player"
mode = "p2-keyed-int-pg-v1"
[a-pg]
implementation = "pgsql"
mode = "a-pg"
streams = [{{ slot = 4, direction = "dial", address = "{LOOPBACK}:{pg_port}", connections = 1 }}]
dial_slot = 4
pool_connections = 1
request_limit_ms = 5000
database = "{DB}"
user = "{RUNTIME}"
password_env = "ACE_P2_I_RUNTIME_PASSWORD"
tls_name = "{PG_DNS}"
ca_pem = {json.dumps(pg_ca)}
'''


class Trace:
    def __init__(self, child):
        self.child, self.data, self.ports = child, b"", {}
        self.after_unknown = None

    def wait(self, pattern, start=0):
        end = time.monotonic() + WAIT
        while not (match := re.search(pattern, self.data[start:])):
            left = end - time.monotonic()
            check(left > 0 and select.select([self.child.stdout], [], [], left)[0], "host-record-timeout")
            chunk = os.read(self.child.stdout.fileno(), 8192)
            check(chunk and len(self.data) + len(chunk) <= 1 << 20, "host-record-eof-or-limit")
            self.data += chunk
        return match

    def actor(self, slot, event, start=0):
        return self.wait(rb"(?m)^" + self.prefix(slot) + event + rb"\n", start)

    def prefix(self, slot):
        return re.escape(f"actor[{self.table[slot][-1]}] ".encode())

    def install(self, startup, writers, api_build, pg_build, old_boot):
        self.wait(re.escape("清单实例已发布".encode()))
        self.table, self.boot = publication(startup, NODE, self.child.pid, PG_SLOTS)
        check(self.boot > old_boot and self.child.poll() is None, "current-five-slot-publication")
        batch = dict(packets(self.table, self.child.pid, self.boot, pg=True))
        # PG/KV 的有效安装回执先于每一条 API 输入；不以 host publish 代替下游配置具证。
        for slot in ("a-pg", "a-kv", *API_SLOTS):
            buf = batch[slot]
            check(0 < len(buf) <= 4096 and writers[slot].write(buf) == len(buf), "bounded-v1-handoff")
            writers[slot].close()
            prefix, target = {
                "a-pg": ("pg-entry installed", ""), "a-kv": ("kv-entry pg-edge installed", ""),
            }.get(slot, ("api-entry installed", f" target={self.table['a-kv'][-1]}"))
            self.actor(slot, re.escape(f"{prefix} slot={slot} boot={self.boot}{target} digest={sha(batch[slot])}".encode()))
            if slot in API_SLOTS:
                self.actor(slot, f"p2-mac-http build={api_build}".encode())
                armed = self.actor(slot, f"p2-mac-http armed slot={slot} port=".encode() + rb"(\d+)")
                self.ports[slot] = int(armed[1])
        self.actor("a-pg", f"p2-mac-pg build={pg_build}".encode())
        check(all(0 < p < 65536 for p in self.ports.values()) and len(set(self.ports.values())) == 3, "owned-ports")
        return {slot: sha(buf) for slot, buf in batch.items()}


@contextmanager
def run_ace(box, store, label, host, libs, identity, config, env, builds, old_boot):
    work = store / label
    work.mkdir(mode=0o700)
    cfg, startup = work / "node.toml", work / "startup"
    cfg.write_text(config)
    cmd = [host, "run-manifest", cfg, libs, identity, "--startup-table", startup]
    with ExitStack() as reads, ExitStack() as writes:
        writers, rds = {}, []
        for slot in PG_SLOTS:
            r, w = os.pipe()
            reads.enter_context(os.fdopen(r, "rb"))
            writers[slot] = writes.enter_context(os.fdopen(w, "wb", buffering=0))
            os.set_blocking(r, False)
            rds.append(r)
            cmd.append(f"{slot}={r}")
        child = subprocess.Popen(cmd, stdin=subprocess.DEVNULL, stdout=subprocess.PIPE, stderr=subprocess.STDOUT,
                                 env={**box.env, **env}, cwd=box.work, pass_fds=rds)
        reads.close()
        trace = Trace(child)
        try:
            handoff = trace.install(startup, writers, *builds, old_boot)
            emit(label + "-installed", boot=trace.boot, batch=handoff, api=builds[0], pg=builds[1])
            yield trace
        finally:
            with cleanup("bounded-ace-shutdown"):
                began = time.monotonic_ns()
                if child.poll() is None:
                    child.send_signal(signal.SIGTERM)
                try:
                    out, _ = child.communicate(timeout=5)
                except subprocess.TimeoutExpired:
                    # 只回收本函数创建的子进程；照实保留有界停失败，不宣称正常退场。
                    child.kill()
                    child.wait(timeout=WAIT)
                    raise Rejected("bounded-ace-shutdown") from None
                ended = time.monotonic_ns()
                trace.data += out
                check(child.returncode == 0 and ended - began <= 5_000_000_000 and len(trace.data) <= 1 << 20
                      and b"shutdown runtime=closed pending=0 actors=0 forced=false listeners=0" in trace.data
                      and b"log drained dropped_full=" not in trace.data, "bounded-ace-shutdown")
                stopped = re.findall(rb'shutdown (stop|gone) alias="([a-z-]+)"', trace.data)
                expected = [(step, slot.encode()) for slot in (*API_SLOTS, "a-kv", "a-pg") for step in (b"stop", b"gone")]
                check(stopped == expected, "original-stop-order")
                if trace.after_unknown is not None:
                    tail = trace.data[trace.after_unknown:]
                    check(tail.count(b"pg-entry put-one source=") == 1 and tail.count(b"p2-mac-http submitted") == 1,
                          "no-rewrite-after-unknown-through-shutdown")
                emit(label + "-closed", elapsed_ns=ended - began, actors=0, listeners=0, pending=0)


class Clients:
    def __init__(self, trace, ca, leaves):
        self.trace, self.ca, self.leaves = trace, ca, leaves

    def connect(self, slot, credential, *, handshake=True, name=API_DNS):
        ctx = ssl.SSLContext(ssl.PROTOCOL_TLS_CLIENT)
        ctx.minimum_version = ctx.maximum_version = ssl.TLSVersion.TLSv1_3
        ctx.hostname_checks_common_name = False
        ctx.options |= ssl.OP_NO_TICKET
        ctx.load_verify_locations(cafile=self.ca)
        ctx.set_alpn_protocols(["http/1.1"])
        if credential is not None:
            ctx.load_cert_chain(*self.leaves[credential])
        stream = socket.create_connection((LOOPBACK, self.trace.ports[slot]), timeout=WAIT)
        try:
            return ctx.wrap_socket(stream, server_hostname=name, do_handshake_on_connect=handshake)
        except BaseException:
            stream.close()
            raise

    def request(self, slot, value=None, *, credential=None):
        with self.connect(slot, credential or slot) as stream:
            send_request(stream, value)
            return answer(stream)


def send_request(stream, value=None, *, headers_only=False):
    check(stream.version() == "TLSv1.3" and not stream.session_reused, "client-full-tls")
    method = b"GET" if value is None else b"PUT"
    stream.sendall(method + b" /p2/value HTTP/1.1\r\nHost: " + API_DNS.encode() + b"\r\nConnection: close\r\n"
                   + (b"\r\n" if value is None else b"Content-Length: 4\r\n\r\n"))
    if value is not None and not headers_only:
        stream.sendall(struct.pack("<i", value))


def answer(stream):
    with http.client.HTTPResponse(stream) as response:
        response.begin()
        data = response.read(1025)
        check(len(data) <= 1024 and (response.status != 200 or len(data) == 12), "bounded-http-reply")
        return response.status, struct.unpack("<iQ", data) if response.status == 200 else None


def wire_debug(edge):
    _, key, codec, rev, opts, req, resp = edge.split()
    return (f"WireContract {{ key: {key}, codec: {[int(codec), int(rev), int(opts)]}, "
            f"request: {list(bytes.fromhex(req))}, response: {list(bytes.fromhex(resp))} }}")


def pg_ops():
    fields = PG_EDGE.split()
    return " ".join(fields[:7]), " ".join(fields[7:])


def delivery(trace, slot, start):
    api, pg = (WRITE_EDGE, pg_ops()[1]) if slot == "a-admin" else (READ_EDGE, pg_ops()[0])
    entry = api.split(" ", 1)[0]
    target = trace.table["a-kv"][-1]
    trace.actor(slot, re.escape(f"p2-mac-http submitted target={target} {api}".encode()), start)
    trace.actor("a-kv", re.escape(f"p2-mac-kv received source={trace.table[slot][-1]} entry={entry} wire={wire_debug(api)}".encode())
                + rb" host_us=[1-9]\d*", start)
    received = trace.actor("a-pg", re.escape(f"p2-mac-pg received source={target} entry=service wire={wire_debug(pg)}".encode())
                           + rb" host_us=([1-9]\d*) " + AT, start)
    return received


def retire(trace, slot, start, status=0):
    return trace.actor(slot, f"p2-mac-http retired status={status} ".encode() + AT, start)


def contract(box, trace, clients, current):
    check(box.sql(KEY_QUERY) == f"{current[0]}/{current[1]}", "authority-before")
    lease = []
    after = (17, current[1] + 1)
    for slot, value, row in (("a-app", None, current), ("a-third", None, current), ("a-admin", 17, after),
                             ("a-app", None, after), ("a-third", None, after)):
        start = len(trace.data)
        check(clients.request(slot, value) == (200, row), "authenticated-roundtrip")
        delivery(trace, slot, start)
        match = trace.actor("a-pg", rb"p2-mac-pg method=160[34] .* session lease=(\d+)", start)
        lease.append(match[1])
        retire(trace, slot, start)
    check(len(set(lease)) == 1 and box.backend() > 0, "one-reused-tls-pool-lease")
    for slot, value in (("a-admin", 17), ("a-third", None)):
        start = len(trace.data)
        check(clients.request(slot, value, credential="a-app") == (403, None), "http-audience-rejected")
        trace.actor(slot, rb"p2-mac-http tls-verified", start)
        trace.actor(slot, rb"p2-mac-http response-selected status=403", start)
        retire(trace, slot, start)
        check(not any(m in trace.data[start:] for m in (b"p2-mac-http submitted", b"p2-mac-kv received", b"p2-mac-pg received")),
              "403-zero-call")
    check(box.sql(KEY_QUERY) == f"17/{after[1]}", "403-authority-unchanged")
    emit("fixed-contract", boot=trace.boot, before=current, after=after, denied=403, denied_rpc=0, reused=True,
         api_wires=[READ_EDGE, WRITE_EDGE], pg_wires=list(pg_ops()))
    return after


def tls_negative(clients):
    for cert, name in ((None, API_DNS), ("foreign", API_DNS), ("a-app", "wrong.p2-i.invalid")):
        start = len(clients.trace.data)
        try:
            with clients.connect("a-app", cert, name=name) as stream:
                send_request(stream)
                answer(stream)
        except (ssl.SSLError, http.client.RemoteDisconnected, ConnectionResetError, BrokenPipeError):
            clients.trace.actor("a-app", rb"p2-mac-http retired status=[1-9]\d* " + AT, start)
            check(b"p2-mac-http submitted" not in clients.trace.data[start:], "invalid-tls-zero-call")
            continue
        raise Rejected("TLS-without-valid-peer-did-not-close")
    emit("tls-negative", missing_client=True, wrong_client_ca=True, wrong_dns=True)


def saturated(trace, clients, row):
    start = len(trace.data)
    with clients.connect("a-app", "a-app") as slow:
        slow.sendall(b"GET /p2/value")  # 保留真实受管流，不在 Hyper 中造假 Pending。
        accepted = trace.actor("a-app", rb"p2-mac-http accepted timer-status=0 " + AT, start)
        trace.actor("a-app", rb"p2-mac-http tls-verified", start)
        with clients.connect("a-app", "a-app", handshake=False) as queued:
            queued.settimeout(0.1)
            try:
                queued.do_handshake()
            except TimeoutError:
                pass
            else:
                raise Rejected("one-slot-not-saturated")
            queued.settimeout(WAIT)
            check(slow.recv(1) == b"", "slow-header-deadline")
            expired = retire(trace, "a-app", start, 10)
            elapsed = instant_ns(expired) - instant_ns(accepted)
            check(elapsed >= 5_000_000_000, "slow-header-no-early-timeout")
            queued.do_handshake()
            send_request(queued)
            check(answer(queued) == (200, row), "accept-wakes-after-capacity")
            retire(trace, "a-app", start + expired.end())
            marks = re.findall(trace.prefix("a-app") + rb"p2-mac-http (accepted timer-status=0|retired status=10)", trace.data[start:])
            check(marks == [b"accepted timer-status=0", b"retired status=10", b"accepted timer-status=0"], "original-capacity-order")
    emit("managed-saturation", boot=trace.boot, slow_elapsed_ns=elapsed, waiting_accept_woke=True)


@contextmanager
def commit_trigger(box, body):
    box.sql(f"CREATE FUNCTION p2_fixture.witness_at_commit() RETURNS trigger LANGUAGE plpgsql AS $$\n"
            f"BEGIN {body} RETURN NEW; END; $$;\n"
            f"CREATE CONSTRAINT TRIGGER witness_at_commit AFTER UPDATE ON {KEY_TABLE} DEFERRABLE INITIALLY DEFERRED "
            "FOR EACH ROW EXECUTE FUNCTION p2_fixture.witness_at_commit();")
    try:
        yield
    finally:
        with cleanup("fixture-fault-drop"):
            box.sql(f"DROP TRIGGER witness_at_commit ON {KEY_TABLE};\nDROP FUNCTION p2_fixture.witness_at_commit();")


ADVISORY = "pg_advisory_xact_lock(21001, 1)"


def faulty_commit(box, trace, clients, row, *, lose_receipt):
    baseline = f"{row[0]}/{row[1]}"
    pid = box.backend()
    start = len(trace.data)
    action = f"PERFORM {ADVISORY};"
    if not lose_receipt:
        action += " RAISE EXCEPTION USING ERRCODE = '23514', MESSAGE = 'fixture rollback';"
    with commit_trigger(box, action), clients.connect("a-admin", "a-admin") as admin:
        with box.lock(f"DO $$ BEGIN PERFORM {ADVISORY}; END; $$;") as blocker:
            send_request(admin, 17)
            delivery(trace, "a-admin", start)
            trace.actor("a-pg", rb"p2-mac-pg method=1604 .* session lease=(\d+)", start)
            box.blocked(pid, blocker, "a.query = 'COMMIT'")
            if lose_receipt:
                # 观察本地已撤原流时控制者仍持锁；DB 不可能已回此 COMMIT 的正常完成标签。
                trace.actor("a-pg", rb"pg-entry put-one commit-unconfirmed", start)
                check(box.sql(KEY_QUERY) == baseline, "commit-still-blocked-at-local-unknown")
        if lose_receipt:
            end = time.monotonic() + WAIT
            while box.sql(f"SELECT count(*) FROM pg_stat_activity WHERE pid = {pid} AND datname = '{DB}' AND usename = '{RUNTIME}';") != "0":
                check(time.monotonic() < end, "old-backend-did-not-retire")
        else:
            check(answer(admin) == (503, None), "real-rollback-rejected")
            trace.actor("a-pg", rb"p2-mac-pg method=1604 .* finished status=2", start)
            retire(trace, "a-admin", start)
    actual = box.sql(KEY_QUERY)
    if lose_receipt:
        check(actual in (baseline, f"17/{row[1]+1}"), "authoritative-original-key-reconciliation")
        trace.after_unknown = start  # 重写计数一直在原本次 host 排空后对账。
        emit("commit-issued-reply-unconfirmed", boot=trace.boot, pg_observed_commit=True, authoritative=actual)
    else:
        check(actual == baseline and clients.request("a-app") == (200, row) and box.backend() != pid, "rollback-and-evict")
        emit("rollback", boot=trace.boot, same_backend_entered_commit=True, authoritative=actual, dirty_lease_evicted=True)


def pool_expiry(box, trace, clients, row):
    pid = box.backend()
    start = len(trace.data)
    short_ns = SHORT_MS * 1_000_000
    locked_read = "a.query LIKE 'SELECT value::pg_catalog.int4,%'"
    with clients.connect("a-app", "a-app") as holder:
        with box.lock(f"LOCK TABLE {KEY_TABLE} IN ACCESS EXCLUSIVE MODE;") as blocker:
            send_request(holder)
            lease = trace.actor("a-pg", rb"p2-mac-pg method=1603 .* session lease=(\d+)", start)
            box.blocked(pid, blocker, locked_read)
            with clients.connect("a-admin", "a-admin") as admin:
                send_request(admin, 17, headers_only=True)
                accept = trace.actor("a-admin", rb"p2-mac-http accepted timer-status=0 " + AT, start)
                # 在实际 accept 已可见之后另计完整 1000 ms，保证解锁晚于原 D，不比较 Python 与 Rust 的绝对钟值。
                release_not_before = time.monotonic_ns() + short_ns
                # 只给解锁留余窗。下跳到接纳的正消耗须用两条同 host 的 Instant 独立核对。
                check(not select.select([admin], [], [], 0.25)[0], "short-body-still-in-progress")
                admin.sendall(struct.pack("<i", 17))
                sent = trace.actor("a-kv", rb"p2-mac-kv pg-pending api-method=1602 remaining_us=([1-9]\d*) " + AT, start)
                received = delivery(trace, "a-admin", start)
                onward = trace.actor("a-pg", rb"p2-mac-pg method=1604 .* budget payload_ms=([1-9]\d*)", start)
                waited = trace.actor("a-pg", rb"p2-mac-pg method=1604 elapsed_us=\d+ remaining_us=([1-9]\d*) " + AT
                                     + rb" lease-wait size=1 max=1 available=0 waiting=1", start)
                expired = trace.actor("a-pg", rb"p2-mac-pg method=1604 elapsed_us=\d+ remaining_us=\d+ " + AT
                                      + rb" lease-expired-before-sql", start)
                accepted_ns, sent_ns, received_ns, waited_ns, expired_ns = map(instant_ns, (accept, sent, received, waited, expired))
                deadline_ns = accepted_ns + short_ns
                check(accepted_ns < sent_ns < received_ns <= waited_ns < expired_ns
                      and 0 < int(waited[1]) <= int(received[1]) <= 1000 * int(onward[1]) < 1000 * SHORT_MS
                      and 0 < int(sent[1]) < 1000 * SHORT_MS, "positive-real-queue-and-borrow-remainders")
                short_retired = trace.actor("a-admin", rb"p2-mac-http retired status=(0|10) " + AT, start)
                if short_retired[1] == b"0":
                    check(answer(admin) == (504, None), "short-http-returned-no-success")
                delay_ns = release_not_before - time.monotonic_ns()
                if delay_ns > 0:
                    select.select([], [], [], delay_ns / 1_000_000_000)
                check(time.monotonic_ns() >= release_not_before, "release-after-original-http-deadline")
                # 控制锁还未释放；独立复核原借户仍在执行那条读，并非已归还后再造 wait。
                box.blocked(pid, blocker, locked_read)
        check(answer(holder) == (200, row), "held-read-completes-after-release")
    retire(trace, "a-app", start)
    finish = trace.actor("a-pg", rb"p2-mac-pg method=1603 elapsed_us=\d+ remaining_us=\d+ " + AT + rb" finished status=0", start)
    finish_ns = instant_ns(finish)  # 成功终态在真实 lease 归还之后，给实际可借时刻一个上界。
    check(max(deadline_ns, expired_ns) < finish_ns and received_ns + short_ns - finish_ns >= 1_000_000,
          "real-release-window-with-original-sql-floor")
    # 同一真实 lease 后续可借，排除 holder 完成时对象其实被销毁而并未归池。
    reuse = len(trace.data)
    check(clients.request("a-app") == (200, row), "short-pool-read-after-release")
    trace.actor("a-pg", rb"p2-mac-pg method=1603 .* session lease=" + lease[1], reuse)
    retire(trace, "a-app", reuse)
    check(box.backend() == pid and box.sql(KEY_QUERY) == f"{row[0]}/{row[1]}"
          and not re.search(rb"p2-mac-pg method=1604 .* session lease=", trace.data[start:]), "pool-expiry-no-sql-no-write")
    emit("short-pool-expiry", boot=trace.boot, api_limit_ms=SHORT_MS, api_accept_ns=accepted_ns, api_deadline_ns=deadline_ns,
         kv_enqueued_ns=sent_ns, pg_accept_ns=received_ns, pg_borrow_ns=waited_ns, pg_expired_ns=expired_ns,
         holder_finished_ns=finish_ns, dispatch_ns=received_ns - sent_ns, holder_lease=int(lease[1]),
         kv_remaining_us=int(sent[1]), pg_incoming_us=int(received[1]), pg_attempt_us=int(waited[1]),
         pg_payload_ms=int(onward[1]), sql_started=False)


def artifacts(root):
    variants = ("base", "api-replacement", "pg-replacement")
    names = [f"lib{lib}.dylib" for lib in LIBS]
    digests = [{lib: sha((root / v / lib).read_bytes()) for lib in names} for v in variants]
    for before, after, only in zip(digests, digests[1:], ("libace_service_api.dylib", "libace_service_pgsql.dylib")):
        check([key for key in names if before[key] != after[key]] == [only], "one-real-library-replacement")
    return dict(zip(variants, digests))


def main(args):
    check(sys.platform == "darwin" and ssl.HAS_TLSv1_3 and 1 <= args.pg_port <= 65535, "mac-test-only")
    os.umask(0o077)
    parent, identity = private_dir(args.scratch), private_dir(args.identity)
    root, host, migrator = args.artifacts.resolve(strict=True), args.host.resolve(strict=True), args.migrator.resolve(strict=True)
    builds = artifacts(root)
    host_hash, migrator_hash = sha(host.read_bytes()), sha(migrator.read_bytes())
    work = Path(tempfile.mkdtemp(prefix="p2i.", dir=parent))
    # 保留至核收并确认进程终止。不要让自动清理吞掉首个失败或删除未收回的 PGDATA。
    emit("owned-scratch", cleanup="only this sandbox after confirmed stop", path=str(work))
    box = Sandbox(work, args.pg_port)
    tls_env, http_ca, leaves = box.tls()
    pg_trust = box.ca("p2-i-pg-ca")
    pg_leaf = box.leaf("p2-i-pg", pg_trust, dns=PG_DNS)
    pg_bad_name = box.leaf("p2-i-pg-wrong-name", pg_trust, dns=PG_WRONG_DNS)
    leaves["foreign"] = box.leaf("p2-i-foreign-client", pg_trust)
    migration_password, runtime_password = secrets.token_hex(32), secrets.token_hex(32)
    env = {**tls_env, "ACE_P2_I_RUNTIME_PASSWORD": runtime_password}
    cfg = manifest(box.port, pg_trust[0].read_text())
    store = work / "ace"
    store.mkdir()
    with box.engine(pg_bad_name, migration_password, runtime_password):
        check(box.sql("SHOW server_version;").split()[0] == "18.6", "bound-pg-version")
        engine = box.sql("SELECT pg_postmaster_start_time();")
        emit("owned-pg", version="18.6", migrator=migrator_hash, engine=sha(engine.encode()))
        box.migrate(migrator, pg_trust[0], migration_password, http_ca, pg_bad_name, pg_leaf)
        old_boot, row = 0, (0, 0)
        for label, marks in zip(builds, (("base", "base"), ("replacement", "base"), ("replacement", "replacement"))):
            check(box.sql("SELECT pg_postmaster_start_time();") == engine, "same-running-engine")
            emit(label + "-artifacts", host=host_hash, libraries=builds[label])
            with ExitStack() as live, run_ace(box, store, label, host, root / label, identity, cfg, env, marks, old_boot) as trace:
                clients = Clients(trace, http_ca, leaves)
                row = contract(box, trace, clients, row)
                old_boot = trace.boot
                if label == "base":
                    tls_negative(clients)
                    saturated(trace, clients, row)
                    pool_expiry(box, trace, clients, row)
                    faulty_commit(box, trace, clients, row, lose_receipt=False)
                if label == "pg-replacement":
                    faulty_commit(box, trace, clients, row, lose_receipt=True)
                held = live.enter_context(clients.connect("a-third", "a-third"))
                held.sendall(b"GET /p2/value")
                trace.actor("a-third", rb"p2-mac-http tls-verified", len(trace.data))
                # run_ace 比客户端 ExitStack 先退出；真正停 ACE 时仍持本代已接纳的慢头流。
                check(not select.select([held], [], [], 0)[0], "accepted-flow-still-live-at-stop")
        check(builds == artifacts(root) and (host_hash, migrator_hash) == (sha(host.read_bytes()), sha(migrator.read_bytes())), "same-artifacts-after")


def cli():
    parser = argparse.ArgumentParser(description=__doc__)
    for arg in ("scratch", "identity", "artifacts", "host", "migrator"):
        parser.add_argument("--" + arg, type=Path, required=True)
    parser.add_argument("--pg-port", type=int, required=True)
    parser.add_argument("--execute-reviewed-mac-case", action="store_true", required=True,
                        help="确认实际回环端点、唯一身份与同版审核已由部署者绑定")
    args = parser.parse_args()
    try:
        main(args)
    except (Rejected, OSError, ValueError, RuntimeError, subprocess.SubprocessError, http.client.HTTPException, struct.error) as exc:
        print("Mac I witness rejected: " + (str(exc) if isinstance(exc, Rejected) else type(exc).__name__), file=sys.stderr)
        return 1
    emit("witness-collected", scope="Mac-only; independent acceptance required")
    return 0


if __name__ == "__main__":
    sys.exit(cli())
