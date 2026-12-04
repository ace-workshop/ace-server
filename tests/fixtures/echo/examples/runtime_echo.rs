//! 通过正式服务根表装载的 echo 夹具；与旧布局检查入口独立构建。
ace_fixture_model::runtime::export_startup_input_service!(
    ace_fixture_model::runtime::Receiver<false>
);
