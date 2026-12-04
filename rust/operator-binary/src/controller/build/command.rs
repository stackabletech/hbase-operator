//! Builds the startup script of the `hbase` container: it copies the mounted config files into
//! the config directory, renders them with the Pod-specific values (listener address and ports,
//! Kerberos realm) and runs the role's HBase process.

use indoc::formatdoc;
use stackable_operator::{
    product_logging::framework::manage_vector_shutdown_file_command,
    utils::COMMON_BASH_TRAP_FUNCTIONS, v2::product_logging::framework::STACKABLE_LOG_DIR,
};

use crate::{
    controller::build::{kerberos::KRB5_CONFIG_PATH, role_group::RoleGroupInputs},
    crd::{CONFIG_DIR_NAME, HbaseRole, LISTENER_VOLUME_DIR},
};

// Mount paths of the config files, which the startup script copies into `CONFIG_DIR_NAME`.
pub(crate) const HDFS_DISCOVERY_TMP_DIR: &str = "/stackable/tmp/hdfs";
pub(crate) const HBASE_CONFIG_TMP_DIR: &str = "/stackable/tmp/hbase";
pub(crate) const HBASE_LOG_CONFIG_TMP_DIR: &str = "/stackable/tmp/log_config";

/// Returns the startup script of the `hbase` container.
pub(crate) fn hbase_container_args(inputs: &RoleGroupInputs) -> String {
    let hbase_role = &inputs.role;
    let https_enabled = inputs.cluster.has_https_enabled();

    formatdoc! {"
        {COMMON_BASH_TRAP_FUNCTIONS}
        {manage_vector_shutdown_file_command}
        prepare_signal_handlers

        mkdir -p {CONFIG_DIR_NAME}
        cp {HDFS_DISCOVERY_TMP_DIR}/hdfs-site.xml {CONFIG_DIR_NAME}
        cp {HDFS_DISCOVERY_TMP_DIR}/core-site.xml {CONFIG_DIR_NAME}
        cp {HBASE_CONFIG_TMP_DIR}/* {CONFIG_DIR_NAME}
        cp {HBASE_LOG_CONFIG_TMP_DIR}/log4j* {CONFIG_DIR_NAME}
        {export_kerberos_realm_commands}
        HBASE_SERVICE_HOST=$(cat {LISTENER_VOLUME_DIR}/default-address/address)
        HBASE_SERVICE_PORT=$(cat {LISTENER_VOLUME_DIR}/default-address/ports/{data_port_name})
        HBASE_INFO_PORT=$(cat {LISTENER_VOLUME_DIR}/default-address/ports/{ui_port_name})
        export HBASE_SERVICE_HOST HBASE_SERVICE_PORT HBASE_INFO_PORT

        config-utils template {CONFIG_DIR_NAME}/hbase-site.xml

        /stackable/containerdebug --output={STACKABLE_LOG_DIR}/containerdebug-state.json --loop &
        /stackable/hbase/bin/hbase {cli_role_name} start &
        wait_for_termination $!
        ",
        manage_vector_shutdown_file_command = manage_vector_shutdown_file_command(STACKABLE_LOG_DIR),
        export_kerberos_realm_commands = if inputs.cluster.has_kerberos_enabled() {
            export_kerberos_realm_commands()
        } else {
            String::new()
        },
        data_port_name = hbase_role.data_port_name(https_enabled),
        ui_port_name = HbaseRole::ui_port_name(https_enabled),
        cli_role_name = hbase_role.cli_role_name(),
    }
}

/// Exports `$KERBEROS_REALM` from the `krb5.conf` of the Pod, which `config-utils` inserts into
/// `hbase-site.xml`, and inserts it into the HDFS discovery files.
fn export_kerberos_realm_commands() -> String {
    formatdoc! {r#"
        KERBEROS_REALM=$(grep -oP 'default_realm = \K.*' {KRB5_CONFIG_PATH})
        export KERBEROS_REALM
        # The HDFS discovery files are not written by the HBase operator and use the dot notation,
        # so they cannot be rendered with config-utils.
        sed -i -e s/\$\{{env\.KERBEROS_REALM\}}/"${{KERBEROS_REALM}}"/g {CONFIG_DIR_NAME}/core-site.xml
        sed -i -e s/\$\{{env\.KERBEROS_REALM\}}/"${{KERBEROS_REALM}}"/g {CONFIG_DIR_NAME}/hdfs-site.xml
        "#
    }
}

#[cfg(test)]
mod tests {
    use indoc::indoc;

    use super::*;
    use crate::{
        controller::build::role_group::{region_server, rest_server},
        test_utils,
    };

    /// [`test_utils::MINIMAL_HBASE_YAML`] with Kerberos enabled.
    const KERBEROS_HBASE_YAML: &str = indoc! {"
        apiVersion: hbase.stackable.tech/v1alpha1
        kind: HbaseCluster
        metadata:
          name: hbase
          namespace: default
          uid: c2c8c5c0-0b5a-4b1e-9f3e-1a2b3c4d5e6f
        spec:
          image:
            productVersion: 2.6.3
          clusterConfig:
            hdfsConfigMapName: simple-hdfs
            zookeeperConfigMapName: simple-znode
            authentication:
              tlsSecretClass: tls
              kerberos:
                secretClass: kerberos
          masters:
            roleGroups:
              default:
                replicas: 1
          regionServers:
            roleGroups:
              default:
                replicas: 1
          restServers:
            roleGroups:
              default:
                replicas: 1
    "};

    /// The startup script of the `default` region server role group of the cluster in `yaml`.
    fn region_server_args(yaml: &str) -> String {
        let cluster = test_utils::validated_cluster_from(&test_utils::hbase_from_yaml(yaml));
        let cluster_info = test_utils::cluster_info();
        let inputs = region_server::inputs(
            &cluster,
            &cluster_info,
            &test_utils::role_group_name("default"),
            test_utils::region_server_role_group_config(&cluster, "default"),
        )
        .expect("inputs are valid");

        hbase_container_args(&inputs)
    }

    #[test]
    fn region_server_starts_with_its_listener_ports() {
        let args = region_server_args(test_utils::MINIMAL_HBASE_YAML);

        assert!(args.contains("/stackable/listener/default-address/ports/regionserver)"));
        assert!(args.contains("/stackable/listener/default-address/ports/ui-http)"));
        assert!(args.contains("/stackable/hbase/bin/hbase regionserver start &"));
    }

    #[test]
    fn rest_server_starts_with_its_listener_ports() {
        let cluster = test_utils::validated_cluster();
        let cluster_info = test_utils::cluster_info();
        let inputs = rest_server::inputs(
            &cluster,
            &cluster_info,
            &test_utils::role_group_name("default"),
            test_utils::rest_server_role_group_config(&cluster, "default"),
        );

        let args = hbase_container_args(&inputs);

        assert!(args.contains("/stackable/listener/default-address/ports/rest-http)"));
        assert!(args.contains("/stackable/hbase/bin/hbase rest start &"));
    }

    #[test]
    fn kerberos_realm_is_only_exported_with_kerberos() {
        assert!(!region_server_args(test_utils::MINIMAL_HBASE_YAML).contains("KERBEROS_REALM"));

        let args = region_server_args(KERBEROS_HBASE_YAML);
        assert!(args.contains(
            "KERBEROS_REALM=$(grep -oP 'default_realm = \\K.*' /stackable/kerberos/krb5.conf)"
        ));
        assert!(args.contains(
            r#"sed -i -e s/\$\{env\.KERBEROS_REALM\}/"${KERBEROS_REALM}"/g /stackable/conf/core-site.xml"#
        ));
        assert!(args.contains(
            r#"sed -i -e s/\$\{env\.KERBEROS_REALM\}/"${KERBEROS_REALM}"/g /stackable/conf/hdfs-site.xml"#
        ));
    }
}
