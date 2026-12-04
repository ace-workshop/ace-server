//! 只给已绑定的独立 Mac 测试库使用；单连接一次性执行原 SQLx Migrator。
use sqlx::{
    ConnectOptions, Connection, PgConnection,
    migrate::{MigrateError, Migrator},
    postgres::{PgConnectOptions, PgSslMode},
};
use std::{
    env,
    ffi::OsStr,
    fs,
    io::{self, Read},
    net::Ipv4Addr,
    num::NonZeroU16,
    os::unix::fs::MetadataExt,
    path::{Path, PathBuf},
    process::ExitCode,
};

const DNS: &str = "pg.p2-i.invalid";
const DATABASE: &str = "p2_i";
const USER: &str = "p2_i_migrator";

enum Rejected {
    Input,
    Connect,
    Migrate,
    Drift,
}

fn main() -> ExitCode {
    match run() {
        Ok(()) => ExitCode::SUCCESS,
        Err(Rejected::Drift) => {
            eprintln!("migrator: version 1 checksum mismatch");
            ExitCode::from(3)
        }
        Err(reason) => {
            // 不输出 DSN、路径、原 SQL 或 driver 错误内容。
            let stage = match reason {
                Rejected::Input => "input",
                Rejected::Connect => "verified connection",
                Rejected::Migrate | Rejected::Drift => "migration",
            };
            eprintln!("migrator: {stage} rejected");
            ExitCode::FAILURE
        }
    }
}

fn run() -> Result<(), Rejected> {
    if !cfg!(target_os = "macos")
        || env::vars_os().any(|(name, _)| name.as_encoded_bytes().starts_with(b"PG"))
    {
        return Err(Rejected::Input);
    }
    let mut args = env::args_os().skip(1);
    let port = args
        .next()
        .and_then(|p| p.to_str()?.parse::<NonZeroU16>().ok())
        .ok_or(Rejected::Input)?;
    let ca = args.next().map(PathBuf::from).ok_or(Rejected::Input)?;
    let source = args.next().map(PathBuf::from).ok_or(Rejected::Input)?;
    if args.next().is_some() || !ca.is_absolute() || !source.is_absolute() {
        return Err(Rejected::Input);
    }
    check_ca(&ca)?;
    let password = read_password(io::stdin().lock())?;
    let options = PgConnectOptions::new_without_pgpass()
        .host(DNS)
        .hostaddr(Ipv4Addr::LOCALHOST)
        .port(port.get())
        .database(DATABASE)
        .username(USER)
        .password(&password)
        .ssl_mode(PgSslMode::VerifyFull)
        .ssl_root_cert(ca)
        .disable_statement_logging();
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .map_err(|_| Rejected::Input)?;
    runtime.block_on(migrate(options, &source))
}

fn ca_override_matches(ca: &Path, file: Option<&OsStr>, dir: Option<&OsStr>) -> bool {
    file == Some(ca.as_os_str()) && dir.is_none()
}

fn check_ca(ca: &Path) -> Result<(), Rejected> {
    if !ca_override_matches(
        ca,
        env::var_os("SSL_CERT_FILE").as_deref(),
        env::var_os("SSL_CERT_DIR").as_deref(),
    ) || fs::canonicalize(ca).map_err(|_| Rejected::Input)? != ca
    {
        return Err(Rejected::Input);
    }
    let parent = ca.parent().ok_or(Rejected::Input)?;
    let dir = fs::symlink_metadata(parent).map_err(|_| Rejected::Input)?;
    let file = fs::symlink_metadata(ca).map_err(|_| Rejected::Input)?;
    if !dir.is_dir()
        || dir.mode() & 0o7777 != 0o700
        || !file.is_file()
        || file.mode() & 0o7777 != 0o600
        || file.uid() != dir.uid()
        || !(1..=16 * 1024).contains(&file.len())
    {
        return Err(Rejected::Input);
    }
    // 0.8.3 在非空文件 override 下不读平台根；目录 override 已禁止，SQLx 另显式读同一文件。
    let roots = rustls_native_certs::load_native_certs();
    if !roots.errors.is_empty() || roots.certs.len() != 1 {
        return Err(Rejected::Input);
    }
    Ok(())
}

fn read_password(reader: impl Read) -> Result<String, Rejected> {
    let mut password = String::new();
    reader
        .take(65)
        .read_to_string(&mut password)
        .map_err(|_| Rejected::Input)?;
    if password.len() != 64 || !password.bytes().all(|b| b.is_ascii_hexdigit()) {
        return Err(Rejected::Input);
    }
    Ok(password)
}

async fn migrate(options: PgConnectOptions, source: &Path) -> Result<(), Rejected> {
    let migrator = Migrator::new(source).await.map_err(|_| Rejected::Migrate)?;
    let mut connection = PgConnection::connect_with(&options)
        .await
        .map_err(|_| Rejected::Connect)?;
    migrator.run(&mut connection).await.map_err(|e| match e {
        MigrateError::VersionMismatch(1) => Rejected::Drift,
        _ => Rejected::Migrate,
    })?;
    connection.close().await.map_err(|_| Rejected::Migrate)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn migration_ca_override_must_be_the_explicit_file_without_a_certificate_directory() {
        let ca = Path::new("/private/sandbox/pg-ca.pem");
        let file = Some(ca.as_os_str());
        assert!(ca_override_matches(ca, file, None));
        assert!(!ca_override_matches(ca, None, None));
        assert!(!ca_override_matches(
            ca,
            Some(OsStr::new("wrong.pem")),
            None
        ));
        assert!(!ca_override_matches(ca, file, Some(OsStr::new(""))));
    }
}
