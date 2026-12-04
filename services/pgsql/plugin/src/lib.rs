//! 独立 PG 业务薄库；复用同库普通根与原本机启动构造，不提供其它入口。
ace_server_sdk::export_startup_input_service!(ace_server_sdk::Actor<ace_pgsql::Pgsql>);
