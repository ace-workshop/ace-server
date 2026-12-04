"""I 的实际启动表及本机 V1 管道交接；不打开网络端点。"""
from contextlib import ExitStack
import hashlib
from io import FileIO
import os
from pathlib import Path
import re
import stat
import struct
import subprocess
import sys

NODE = 21001
REMOTE_NODE = 21002
SLOTS = {"a-app": "api", "a-third": "api", "a-admin": "api", "a-kv": "example.player"}
I_REMOTE_A = SLOTS | {"a-members": "cluster"}
I_REMOTE_B = {"b-members": "cluster", "b-pg": "pgsql"}
READ, WRITE = 0x641, 0x642


def publication(path, node, pid, slots):
    # 对照整份本次启动表，不从日志或后续的名字解析填地址。
    st = path.lstat()
    if (not stat.S_ISREG(st.st_mode) or st.st_uid != os.geteuid()
            or st.st_mode & 0o077 or st.st_size > 65536):
        raise ValueError("启动实表不是本次受保护的有限普通文件")
    with path.open("rb") as f:
        def unpack(fmt):
            return struct.unpack(fmt, f.read(struct.calcsize(fmt)))

        def name():
            length, = unpack("<I")
            if not 1 <= length <= 128:
                raise ValueError("启动槽长度无效")
            return f.read(length).decode("utf-8")

        if f.read(12) != b"ACE-START/1\n":
            raise ValueError("启动实表版本不匹配")
        actual, n, boot, count = unpack("<IHQI")
        if (actual, n, count) != (pid, node, len(slots)) or not 0 < boot < 1 << 48:
            raise ValueError("并非本次部署的进程、节点或完整清单")
        table, addresses = {}, set()
        for _ in range(count):
            slot, implementation = name(), name()
            address, = unpack("<Q")
            if (slot in table or slots.get(slot) != implementation or address in addresses
                    or address >> 48 != node or not address % (1 << 48)):
                raise ValueError("原启动槽、实现或精确地址不匹配")
            table[slot] = (slot, implementation, node, boot, address)
            addresses.add(address)
        if f.read(1) or set(table) != set(slots):
            raise ValueError("实表缺槽或有额外字节")
    return table, boot


def sha(data):
    return hashlib.sha256(data).hexdigest()


def wire(method, shape, reply="fixture.KeyValue/1{0:value:!i32;1:version:!u64}"):
    return f"{method} 1 1 1 {sha(shape.encode())} {sha(reply.encode())}"


READ_EDGE = "player-none " + wire(READ, "fixture.ReadKey/1{0:key:!utf8(p2-int-1)}")
WRITE_EDGE = "service " + wire(WRITE, "fixture.WriteKey/1{0:key:!utf8(p2-int-1);1:value:!i32}")
PG_SLOTS = SLOTS | {"a-pg": "pgsql"}
PG_REPLY = "fixture.pgsql.ValueVersion/1{0:value:!i32;1:version:!u64}"
PG_EDGE = " ".join(f"service {wire(method, request, PG_REPLY)}" for method, request in (
    (1603, "fixture.pgsql.ReadOne/1{0:budget_ms:!u32}"),
    (1604, "fixture.pgsql.PutOne/1{0:budget_ms:!u32;1:value:!i32}"),
))


def _packet(table, pid, node, boot, slot, pg_slot):
    def row(tag, name):
        return " ".join(map(str, (tag, *table[name])))

    def contract(name):
        return WRITE_EDGE if name == "a-admin" else READ_EDGE

    lines = [f"ACE-API-ENTRY/1 {pid} {node} {boot}", row("self", slot)]
    if slot == "a-kv":
        lines.extend(f"{row('from', source)} {contract(source)}" for source in SLOTS if source != slot)
        if pg_slot is not None:
            lines.append(f"{row('to', pg_slot)} {PG_EDGE}")
    elif slot == pg_slot:
        lines.append(f"{row('from', 'a-kv')} {PG_EDGE}")
    else:
        lines.append(f"{row('to', 'a-kv')} {contract(slot)}")
    return ("\n".join(lines) + "\n").encode()


def packets(table, pid, boot, *, pg=False):
    # table 须来自本次 publication() 核验；这里只裁表，不创建进程或授予端点。
    slots = PG_SLOTS if pg else SLOTS
    if table.keys() != slots.keys():
        raise ValueError("实表与本次所选 I 变体不一致")
    for slot in slots:
        yield slot, _packet(table, pid, NODE, boot, slot, "a-pg" if pg else None)


def two_node_handoff(a_table, a_pid, b_table, b_pid, *, node, writers):
    """核完两张实表后返回仅写本机原槽的单次交接函数；值为接收回执应匹配的摘要。

    调用方须已将两个活 PID 和原始实表（本地或同字节私有副本）绑定到同批启动，
    独持本机匿名管道写端。每次核实该槽回执再写下一槽；首败关闭余管并收回本批主机。
    """
    a, a_boot = publication(a_table, NODE, a_pid, I_REMOTE_A)
    b, b_boot = publication(b_table, REMOTE_NODE, b_pid, I_REMOTE_B)
    if node == NODE:
        slots, pid, boot = ("a-kv", "a-app", "a-third", "a-admin"), a_pid, a_boot
    elif node == REMOTE_NODE:
        slots, pid, boot = ("b-pg",), b_pid, b_boot
    else:
        raise ValueError("不是本次所选的两个节点")
    if writers.keys() != set(slots):
        raise ValueError("V1 写端不是本机完整原槽集")

    table = a | b
    prepared, seen = [], set()
    for slot in slots:
        w = writers[slot]
        if not isinstance(w, FileIO) or not w.writable():
            raise ValueError("V1 要求独占的无缓冲管道写端")
        st = os.fstat(w.fileno())
        pipe = (st.st_dev, st.st_ino)
        if not stat.S_ISFIFO(st.st_mode) or pipe in seen:
            raise ValueError("V1 写端不是互异管道")
        seen.add(pipe)
        payload = _packet(table, pid, node, boot, slot, "b-pg")
        if not 0 < len(payload) <= 4096:
            raise ValueError("V1 交接超出原字节界")
        prepared.append((slot, w, payload))

    pending = iter(prepared)
    next_input = next(pending)

    def install(slot):
        nonlocal next_input
        current, next_input = next_input, None
        if current is None or slot != current[0]:
            raise ValueError("V1 交接槽错序或已封口")
        _, w, payload = current
        with w:  # 单次写完关闭；失败不重试或推进后继槽。
            if w.write(payload) != len(payload):
                raise OSError("V1 交接未完整写入")
        next_input = next(pending, None)
        return sha(payload)

    return install


def api_entry(work, host, libdir, Host, wait):
    identity = work / "identity"
    manifest = Path("tests/fixtures/api-entry.toml").read_bytes()
    ext = "dylib" if sys.platform == "darwin" else "so"
    files = [host, *(libdir / f"lib{lib}.{ext}" for lib in ("ace_fixture_bootstrap", "ace_service_api", "ace_fixture_player"))]

    def binaries():
        return "".join(f"{sha(p.read_bytes())}  {p.resolve(strict=True)}\n" for p in files)

    before = binaries()
    (work / "binaries-before.sha256").write_text(before)
    print(f"api-entry work={work}\n{before}", end="", flush=True)
    subprocess.run([host, "provision-new", str(NODE), identity], check=True, timeout=wait)

    def case(name, valid):
        d = work / name
        d.mkdir(mode=0o700)
        cfg, startup = d / "node.toml", d / "startup"
        cfg.write_bytes(manifest)
        cmd = [host, "run-manifest", cfg, libdir, identity, "--startup-table", startup]
        with ExitStack() as writes, ExitStack() as reads, (d / "host.log").open("wb", buffering=0) as log:
            read_fds, writers = {}, {}
            for slot in SLOTS:
                r, w = os.pipe()
                reads.enter_context(os.fdopen(r, "rb"))
                writers[slot] = writes.enter_context(os.fdopen(w, "wb", buffering=0))
                os.set_blocking(r, False)
                read_fds[slot] = r
                cmd.append(f"{slot}={r}")
            (d / "deployment.sha256").write_text(before + f"{sha(manifest)}  {cfg}\n")
            with subprocess.Popen(cmd, stdin=subprocess.PIPE, stdout=subprocess.PIPE,
                                  stderr=subprocess.STDOUT, pass_fds=tuple(read_fds.values())) as p:
                reads.close()  # 启动器不保留任何读端。
                h = Host(p, log)
                print(f"api-entry {name}: pid={p.pid} command={' '.join(map(str, cmd))}", flush=True)
                try:
                    h.wait("清单实例已发布".encode())
                    table, boot = publication(startup, NODE, p.pid, SLOTS)
                    assert p.poll() is None
                    addresses = {slot: row[-1] for slot, row in table.items()}
                    target = addresses["a-kv"]
                    print(f"api-entry {name}: published pid={p.pid} node={NODE} boot={boot} slots={addresses}", flush=True)
                    data = dict(packets(table, p.pid, boot))
                    if not valid:
                        data["a-kv"] += b"\n"  # 完整 EOF 后有额外行，必须拒装整份。
                    for slot, payload in data.items():
                        assert 0 < len(payload) <= 4096
                        (d / f"{slot}.input").write_bytes(payload)

                    def actor(slot, text):
                        line = f"actor[{addresses[slot]}] {text}"
                        return h.wait(rb"(?m)^" + re.escape(line.encode()) + rb"$")

                    def install(slot):
                        payload = data[slot]
                        assert writers[slot].write(payload) == len(payload)
                        writers[slot].close()
                        receipt = ("kv-entry installed" if slot == "a-kv" else "api-entry installed")
                        dest = "" if slot == "a-kv" else f" target={target}"
                        actor(slot, f"{receipt} slot={slot} boot={boot}{dest} digest={sha(payload)}")

                    def seen(verdict, slot, entry, method, value, version):
                        return f"kv-entry {verdict} source={addresses[slot]} entry={entry} method={method} codec=1/1/1 value={value} version={version}"

                    result = "raw bytes/bytes player-none ok value=17 version=1"
                    if valid:
                        install("a-kv")
                        install("a-admin")
                        actor("a-admin", "api-entry write typed service ok value=17 version=1")
                        actor("a-admin", "api-entry probe admin-read remote=2")
                        install("a-app")
                        actor("a-app", f"api-entry read {result}")
                        actor("a-app", "api-entry probe app-player-write submit=9")
                        actor("a-app", "api-entry probe app-service-write remote=2")
                        actor("a-app", "api-entry probe app-service-read remote=2")
                        actor("a-app", f"api-entry reread {result}")
                        install("a-third")
                        actor("a-third", f"api-entry read {result}")
                        delivered = [
                            seen("write", "a-admin", "service", WRITE, 0, 0),
                            seen("denied", "a-admin", "service", READ, 17, 1),
                            seen("read", "a-app", "player-none", READ, 17, 1),
                            seen("denied", "a-app", "service", WRITE, 17, 1),
                            seen("denied", "a-app", "service", READ, 17, 1),
                            seen("read", "a-app", "player-none", READ, 17, 1),
                            seen("read", "a-third", "player-none", READ, 17, 1),
                        ]
                    else:
                        w = writers["a-kv"]
                        assert w.write(data["a-kv"][:-1]) == len(data["a-kv"]) - 1
                        # 整份有效前缀已写，但写端仍开；用实际入站证明在 EOF 前不授予。
                        install("a-app")
                        actor("a-app", "api-entry read remote=2")
                        first = seen("closed", "a-app", "player-none", READ, 0, 0)
                        actor("a-kv", first)
                        assert w.write(data["a-kv"][-1:]) == 1
                        w.close()
                        actor("a-kv", "kv-entry install-closed status=9")
                        install("a-admin")
                        actor("a-admin", "api-entry write remote=2")
                        install("a-third")
                        actor("a-third", "api-entry read remote=2")
                        delivered = [first, seen("closed", "a-admin", "service", WRITE, 0, 0),
                                     seen("closed", "a-third", "player-none", READ, 0, 0)]
                finally:
                    try:
                        out, _ = p.communicate(input=b"x", timeout=wait)
                    except subprocess.TimeoutExpired:
                        p.kill()
                        out, _ = p.communicate(timeout=wait)
                        log.write(out)
                        raise
                    log.write(out)
                    h.data += out
                assert p.returncode == 0 and b"shutdown runtime=closed pending=0 actors=0 forced=false" in h.data
                assert h.data.count(b"api-entry installed slot=") == 3
                assert h.data.count(b"kv-entry installed slot=") == int(valid)
                assert h.data.count(b"kv-entry applied ") == int(valid) and b"api-entry fixture-error" not in h.data
                if valid:
                    assert b"kv-entry applied key=p2-int-1 before=0/0 after=17/1" in h.data
                    assert b"install-closed" not in h.data
                # 精确计入所有实际到达 KV 的信封；host 拒绝的 Player 写绝不能出现在此序列。
                prefix = re.escape(f"actor[{target}] ".encode())
                observed = re.findall(rb"(?m)^" + prefix + rb"(kv-entry (?:read|write|denied|closed) .*)$", h.data)
                assert observed == [line.encode() for line in delivered], (observed, delivered, log.name)
                print(f"api-entry {name}: exit=0, actual KV envelopes={len(observed)}, applied={int(valid)} log={log.name}", flush=True)
                return boot, set(addresses.values())

    first, a = case("fixed-edges", True)
    second, b = case("eof-closed", False)
    assert second > first and not a & b
    after = binaries()
    (work / "binaries-after.sha256").write_text(after)
    assert before == after
    print("api-entry: two real Player reads, one fixed Service write; host/target denials distinct; EOF failure stays closed", flush=True)
