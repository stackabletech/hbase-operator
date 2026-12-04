//! Builds the preStop hook script of the region servers, which runs the region mover. Kept out of
//! the `crd` module so it stays a pure API definition.

use indoc::formatdoc;
use shell_escape::escape;
use stackable_operator::shared::time::Duration;

use crate::crd::{LISTENER_VOLUME_DIR, RegionMover};

/// Time reserved before the graceful shutdown deadline, subtracted from the configured timeout so
/// the region move finishes before the pod is terminated.
const DEFAULT_REGION_MOVER_DELTA_TO_SHUTDOWN: Duration = Duration::from_minutes_unchecked(1);

/// Returns the script of the region server's preStop hook, which moves the regions to the other
/// region servers before Kubernetes sends SIGTERM to the region server, or `None` if the region
/// mover is disabled.
///
/// The hook counts towards the termination grace period, so the region mover's timeout reserves
/// [`DEFAULT_REGION_MOVER_DELTA_TO_SHUTDOWN`] of the graceful shutdown timeout for the region
/// server's shutdown.
///
/// The region server registers with the address and port of its listener, which can differ from
/// the container port (e.g. a NodePort), so the region mover must use them as well.
///
/// The output of a preStop hook is not part of the container log, so it is written to the stdout
/// of the container's main process instead.
pub fn pre_stop_script(
    region_mover: &RegionMover,
    graceful_shutdown_timeout: Duration,
    data_port_name: &str,
) -> Option<String> {
    if !region_mover.run_before_shutdown {
        return None;
    }

    let max_threads = region_mover.max_threads;
    let timeout = if graceful_shutdown_timeout > DEFAULT_REGION_MOVER_DELTA_TO_SHUTDOWN {
        graceful_shutdown_timeout - DEFAULT_REGION_MOVER_DELTA_TO_SHUTDOWN
    } else {
        graceful_shutdown_timeout
    }
    .as_secs();
    let noack = if region_mover.ack { "" } else { " --noack" };
    let additional_options = region_mover
        .cli_opts
        .iter()
        .flat_map(|cli_opts| &cli_opts.additional_mover_options)
        .map(|option| format!(" {}", escape(option.into())))
        .collect::<String>();

    Some(formatdoc! {"
        HBASE_SERVICE_HOST=$(cat {LISTENER_VOLUME_DIR}/default-address/address)
        HBASE_SERVICE_PORT=$(cat {LISTENER_VOLUME_DIR}/default-address/ports/{data_port_name})
        echo 'Start unloading the regions' >> /proc/1/fd/1 2>&1
        /stackable/hbase/bin/hbase org.apache.hadoop.hbase.util.RegionMover --regionserverhost \"${{HBASE_SERVICE_HOST}}:${{HBASE_SERVICE_PORT}}\" --operation unload --maxthreads {max_threads} --timeout {timeout}{noack}{additional_options} >> /proc/1/fd/1 2>&1
        echo 'Done unloading the regions' >> /proc/1/fd/1 2>&1"
    })
}

#[cfg(test)]
mod tests {
    use rstest::rstest;
    use stackable_operator::shared::time::Duration;

    use super::pre_stop_script;
    use crate::crd::{HbaseRole, RegionMover, RegionMoverExtraCliOpts};

    /// An enabled region mover with the default settings.
    fn region_mover() -> RegionMover {
        RegionMover {
            run_before_shutdown: true,
            max_threads: 1,
            ack: true,
            cli_opts: None,
        }
    }

    #[test]
    fn no_script_when_disabled() {
        let region_mover = RegionMover {
            run_before_shutdown: false,
            ..region_mover()
        };

        assert_eq!(
            pre_stop_script(
                &region_mover,
                Duration::from_minutes_unchecked(5),
                "regionserver"
            ),
            None
        );
    }

    /// The timeout reserves one minute for the region server's shutdown, unless the graceful
    /// shutdown timeout is not longer than that (no underflow).
    #[rstest]
    #[case::default(HbaseRole::DEFAULT_REGION_SERVER_GRACEFUL_SHUTDOWN_TIMEOUT, 3540)]
    #[case::above_delta(Duration::from_minutes_unchecked(5), 240)]
    #[case::at_delta(Duration::from_minutes_unchecked(1), 60)]
    #[case::below_delta(Duration::from_secs(30), 30)]
    fn timeout_reserves_time_for_the_shutdown(
        #[case] graceful_shutdown_timeout: Duration,
        #[case] expected_timeout: u64,
    ) {
        let script = pre_stop_script(&region_mover(), graceful_shutdown_timeout, "regionserver")
            .expect("the region mover is enabled");

        assert!(script.contains(&format!(
            "--operation unload --maxthreads 1 --timeout {expected_timeout} >> /proc/1/fd/1 2>&1"
        )));
    }

    #[test]
    fn script_unloads_the_regions_of_the_listener_address() {
        let region_mover = RegionMover {
            ack: false,
            cli_opts: Some(RegionMoverExtraCliOpts {
                additional_mover_options: vec!["--foo".to_owned(), "a b".to_owned()],
            }),
            ..region_mover()
        };

        let script = pre_stop_script(
            &region_mover,
            Duration::from_minutes_unchecked(5),
            "regionserver",
        )
        .expect("the region mover is enabled");

        assert!(script.contains(
            "HBASE_SERVICE_PORT=$(cat /stackable/listener/default-address/ports/regionserver)"
        ));
        assert!(script.contains(
            "RegionMover --regionserverhost \"${HBASE_SERVICE_HOST}:${HBASE_SERVICE_PORT}\" --operation unload --maxthreads 1 --timeout 240 --noack --foo 'a b' >> /proc/1/fd/1 2>&1"
        ));
    }
}
