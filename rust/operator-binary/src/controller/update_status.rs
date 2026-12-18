//! The update_status step in the HbaseCluster controller.

use snafu::{ResultExt, Snafu};
use stackable_operator::{
    client::Client,
    k8s_openapi::api::apps::v1::StatefulSet,
    kube::core::DeserializeGuard,
    status::condition::{
        compute_conditions, operations::ClusterOperationsConditionBuilder,
        statefulset::StatefulSetConditionBuilder,
    },
    v2::cluster_status,
};
use strum::{EnumDiscriminants, IntoStaticStr};

use crate::{
    built_info,
    controller::{Applied, CONTROLLER_NAME, KubernetesResources, OPERATOR_NAME, PRODUCT_NAME},
    crd::{HBASE_OPERATOR_NAME, HbaseClusterStatus, v1alpha1},
};

#[derive(Snafu, Debug, EnumDiscriminants)]
#[strum_discriminants(derive(IntoStaticStr))]
pub enum Error {
    #[snafu(display("failed to update status"))]
    ApplyStatus {
        source: stackable_operator::client::Error,
    },
}

type Result<T, E = Error> = std::result::Result<T, E>;

/// Patches the conditions in the status of the [`v1alpha1::HbaseCluster`] after a reconciliation
/// failed.
///
/// All other status fields are not part of the patch and keep their values. There are no applied
/// resources, so the deployed StatefulSets are listed instead.
///
/// `observedGeneration` is not changed, so that a value lower than `metadata.generation` shows
/// that the current spec is not applied.
///
/// The error is not part of the status. The controller publishes it as a Kubernetes Event.
///
/// `hbase` may be invalid, i.e. it could not be deserialized. The status is updated in this case as
/// well.
pub async fn update_status_after_error(
    client: &Client,
    hbase: &DeserializeGuard<v1alpha1::HbaseCluster>,
) {
    let stateful_sets = cluster_status::list_deployed_workloads::<StatefulSet>(
        client,
        &PRODUCT_NAME,
        &OPERATOR_NAME,
        &CONTROLLER_NAME,
        hbase,
    )
    .await;
    let ss_cond_builder = StatefulSetConditionBuilder::from_stateful_sets(stateful_sets);

    cluster_status::update_status_after_error(
        client,
        &hbase.0,
        |hbase| &hbase.spec.cluster_operation,
        &[&ss_cond_builder],
    )
    .await;
}

/// Computes the cluster status from the applied resources and patches it onto the
/// [`v1alpha1::HbaseCluster`]. Takes [`KubernetesResources<Applied>`] so the type system
/// proves the status derives from applied resources, not merely built ones.
///
/// The status is only patched if it changed, so that the operator does not trigger its own watch.
pub async fn update_status(
    client: &Client,
    hbase: &v1alpha1::HbaseCluster,
    applied: &KubernetesResources<Applied>,
) -> Result<()> {
    let status = build_status(hbase, applied.stateful_sets.clone());

    if hbase.status.as_ref() != Some(&status) {
        client
            .apply_patch_status(HBASE_OPERATOR_NAME, hbase, &status)
            .await
            .context(ApplyStatusSnafu)?;
    }

    Ok(())
}

fn build_status(
    hbase: &v1alpha1::HbaseCluster,
    stateful_sets: Vec<StatefulSet>,
) -> HbaseClusterStatus {
    // HBase consists only of StatefulSets.
    let ss_cond_builder = StatefulSetConditionBuilder::from_stateful_sets(Some(stateful_sets));

    let cluster_operation_cond_builder =
        ClusterOperationsConditionBuilder::new(&hbase.spec.cluster_operation);

    // A paused reconciliation succeeds without applying the spec, so the operator version which
    // applied it keeps its value.
    let reconciled_by_operator_version = if hbase.spec.cluster_operation.reconciliation_paused {
        hbase
            .status
            .as_ref()
            .and_then(|status| status.reconciled_by_operator_version.clone())
    } else {
        Some(built_info::PKG_VERSION.to_owned())
    };

    HbaseClusterStatus {
        conditions: compute_conditions(hbase, &[&ss_cond_builder, &cluster_operation_cond_builder]),
        observed_generation: hbase.metadata.generation,
        reconciled_by_operator_version,
    }
}

#[cfg(test)]
mod tests {
    use stackable_operator::{
        k8s_openapi::api::apps::v1::{StatefulSetSpec, StatefulSetStatus},
        status::condition::{ClusterCondition, ClusterConditionStatus, ClusterConditionType},
    };

    use super::*;
    use crate::test_utils::minimal_hbase;

    /// A cluster at the given generation, as it is before its first reconciliation.
    fn hbase(generation: i64) -> v1alpha1::HbaseCluster {
        let mut hbase = minimal_hbase();
        hbase.metadata.generation = Some(generation);
        hbase
    }

    fn stateful_set(replicas: i32, available_replicas: i32) -> StatefulSet {
        StatefulSet {
            spec: Some(StatefulSetSpec {
                replicas: Some(replicas),
                ..StatefulSetSpec::default()
            }),
            status: Some(StatefulSetStatus {
                available_replicas: Some(available_replicas),
                ..StatefulSetStatus::default()
            }),
            ..StatefulSet::default()
        }
    }

    fn condition(
        conditions: &[ClusterCondition],
        type_: ClusterConditionType,
    ) -> &ClusterCondition {
        conditions
            .iter()
            .find(|condition| condition.type_ == type_)
            .expect("the condition should be set")
    }

    #[test]
    fn successful_reconciliation_sets_the_observed_generation_and_the_operator_version() {
        let status = build_status(&hbase(2), vec![stateful_set(1, 1)]);

        assert_eq!(Some(2), status.observed_generation);
        assert_eq!(
            Some(built_info::PKG_VERSION),
            status.reconciled_by_operator_version.as_deref()
        );
        assert_eq!(
            ClusterConditionStatus::True,
            condition(&status.conditions, ClusterConditionType::Available).status
        );
    }

    #[test]
    fn paused_reconciliation_keeps_the_operator_version() {
        let mut hbase = hbase(1);
        hbase.status = Some(HbaseClusterStatus {
            reconciled_by_operator_version: Some("previous-version".to_owned()),
            ..HbaseClusterStatus::default()
        });
        hbase.metadata.generation = Some(2);
        hbase.spec.cluster_operation.reconciliation_paused = true;

        let status = build_status(&hbase, vec![stateful_set(1, 1)]);

        assert_eq!(Some(2), status.observed_generation);
        assert_eq!(
            Some("previous-version"),
            status.reconciled_by_operator_version.as_deref()
        );
    }

    #[test]
    fn status_is_unchanged_if_nothing_changed() {
        let mut hbase = hbase(1);
        hbase.status = Some(build_status(&hbase, vec![stateful_set(1, 1)]));

        let status = build_status(&hbase, vec![stateful_set(1, 1)]);

        assert_eq!(hbase.status, Some(status));
    }

    #[test]
    fn cluster_without_stateful_sets_is_not_available() {
        let status = build_status(&hbase(1), vec![]);

        assert_eq!(
            ClusterConditionStatus::False,
            condition(&status.conditions, ClusterConditionType::Available).status
        );
    }
}
