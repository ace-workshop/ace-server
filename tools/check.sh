#!/bin/sh
# 从任意目录运行同一套本地/CI 验证。任何必要命令失败即退出。
set -eu
root=$(CDPATH= cd -- "$(dirname -- "$0")/.." && pwd)
cd "$root"
cargo fmt --all -- --check
cargo clippy --workspace --all-targets --all-features --locked -- -D warnings
cargo test --workspace --all-features --locked
RUSTDOCFLAGS="-D warnings" cargo doc --workspace --no-deps --all-features --locked
# release 全 workspace 构建与实际装载在末尾的 smoke-abi.sh 一起执行。
cargo test -p ace-server-sdk -p ace-codec --no-default-features --locked
# 生产宿主的正常 feature、纯帧、纯调用方与无默认服务分别求解。
check_tree() {
    pkg=$1; forbidden=$2; shift 2
    tree=$(cargo tree --locked --edges normal --prefix none -p "$pkg" "$@")
    if printf '%s\n' "$tree" | grep -Eq "^($forbidden) "; then
        printf '依赖方向错误：%s %s\n' "$pkg" "$*" >&2; exit 1
    fi
}
ace='ace-serialize(-derive)?'
roles='ace-role-(gateway|watchdog|cluster|pgsql)'
pg='ace-(role-)?pgsql|ace-service-pgsql|tokio-postgres|deadpool|rustls|tokio-rustls'
http='hyper|http(-body(-util)?|date)?|httparse'
for pkg in ace-server-host ace-server-sdk ace-codec ace-net-proto; do
    check_tree "$pkg" "$ace|$roles" --no-default-features
done
native_runtime='ace-server-(host|abi|local|sdk)|abi_stable|tokio|bevy(_.*)?'
native="$native_runtime|$roles"
check_tree ace-server-host "ace-codec|$ace|$roles|$pg|$http|ace-(gateway|watchdog|cluster|bootstrap|fixture-bootstrap|server-sdk|example-protocol)"
check_tree ace-server-sdk "$roles|$pg|tokio|hyper|ace-server-host"
check_tree ace-server-sdk "$roles|$pg|tokio|hyper|ace-server-host" --no-default-features
pg_protocol="$native_runtime|ace-role-(gateway|watchdog|cluster)|ace-(pgsql|service-pgsql|api)|tokio-postgres|deadpool|rustls|tokio-rustls"
check_tree ace-role-pgsql "$ace|$pg_protocol" --no-default-features
check_tree ace-role-pgsql "$pg_protocol" --features codec_ace
check_tree ace-fixture-player "$pg"
check_tree ace-service-api "$pg|$http" --edges normal,build
# HTTP 仅为单独选装的库；检查实际 lib 的正常/构建边，不用 workspace 特性并集代替。
for pkg in ace-api ace-fixture-model; do
    check_tree "$pkg" "$http" --edges normal,build
    http_features=$(cargo tree --locked --edges normal,build --prefix none --format '{p}|{f}' -p "$pkg" --no-default-features --features http1)
    if ! printf '%s\n' "$http_features" | grep -Fxq 'hyper v1.13.0|http1,server' ||
       ! printf '%s\n' "$http_features" | grep -Fxq 'http-body-util v0.1.3|' ||
       printf '%s\n' "$http_features" | grep -Eq "^($pg|h2|hyper-util|ace-server-host) " ||
       printf '%s\n' "$http_features" | grep '^tokio v' | grep -Eqv '^tokio v[^|]+\|(default,)?sync( \(\*\))?$'; then
        printf '%s HTTP/1 库依赖或运行时特性超出约定\n' "$pkg" >&2; exit 1
    fi
    printf '%s HTTP/1 独立库：hyper 1.13.0 http1,server；http-body-util 0.1.3 无默认；Tokio 仅 sync\n' "$pkg"
    cargo build -p "$pkg" --lib --release --no-default-features --features http1 --locked
done
check_tree ace-service-pgsql 'ace-server-host|ace-fixture-.*|bevy(_.*)?'
pg_features=$(cargo tree --locked --edges normal --prefix none --format '{p}|{f}' -p ace-service-pgsql)
if printf '%s\n' "$pg_features" | grep -Eq '^tokio v[^|]+\|(.*,)?(net|time|rt|rt-multi-thread|fs|process|signal|full)(,| |$)|^tokio-postgres v[^|]+\|(.*,)?runtime(,| |$)|^deadpool(-runtime)? v[^|]+\|(.*,)?(default|unmanaged|rt_[^ ,]+|tokio_1|smol_2|async-std_1)(,| |$)|^rustls v[^|]+\|(.*,)?(default|aws_lc_rs|tls12)(,| |$)'; then
    printf 'PG 薄库引入了禁用的运行时或 TLS 特性\n' >&2; exit 1
fi
check_tree ace-net-proto "ace-transport|kcp|ace-codec|$ace|$native"
check_tree ace-transport "ace-codec|$ace|$native"
check_tree ace-example-protocol "$ace|$native"
check_tree ace-test-client "$native"
check_tree ace-test-client "$ace|$native" --no-default-features
for pkg in ace-api ace-gateway ace-watchdog ace-cluster ace-fixture-player ace-fixture-caller ace-fixture-echo ace-fixture-policy; do
    check_tree "$pkg" "$ace|ace-server-host" --no-default-features
done
# 角色薄入口是 examples，连同 dev 边求解禁默认构建。
check_tree ace-fixture-policy "$ace|ace-server-host" --no-default-features --edges normal,dev
cargo test -p ace-fixture-policy --no-default-features --locked
cargo test -p ace-test-client --no-default-features --locked
python3 -B tools/role-smoke.py
