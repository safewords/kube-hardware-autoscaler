//! Resource quantity parsing and pod/node resource accounting.

use std::collections::BTreeMap;

use k8s_openapi::api::core::v1::{Node, Pod};
use k8s_openapi::apimachinery::pkg::api::resource::Quantity;

use crate::crd::ResourceAmounts;

/// Parses a Kubernetes quantity into a value scaled by `scale`
/// (use 1000 for CPU millicores, 1 for bytes). Returns `None` for garbage.
pub fn parse_quantity(q: &str, scale: f64) -> Option<i64> {
    let q = q.trim();
    if q.is_empty() {
        return None;
    }
    const SUFFIXES: &[(&str, f64)] = &[
        ("Ki", 1024.0),
        ("Mi", 1048576.0),
        ("Gi", 1073741824.0),
        ("Ti", 1099511627776.0),
        ("Pi", 1125899906842624.0),
        ("Ei", 1152921504606846976.0),
        ("n", 1e-9),
        ("u", 1e-6),
        ("m", 1e-3),
        ("k", 1e3),
        ("M", 1e6),
        ("G", 1e9),
        ("T", 1e12),
        ("P", 1e15),
        ("E", 1e18),
    ];
    let (number, multiplier) = SUFFIXES
        .iter()
        .find_map(|(s, m)| q.strip_suffix(s).map(|n| (n, *m)))
        .unwrap_or((q, 1.0));
    // Decimal exponent form such as "1e3" is handled by f64 parsing.
    let value: f64 = number.parse().ok()?;
    Some((value * multiplier * scale).ceil() as i64)
}

fn get(map: &BTreeMap<String, Quantity>, key: &str, scale: f64) -> i64 {
    map.get(key).and_then(|q| parse_quantity(&q.0, scale)).unwrap_or(0)
}

fn amounts(map: &BTreeMap<String, Quantity>) -> ResourceAmounts {
    ResourceAmounts {
        cpu_millis: get(map, "cpu", 1000.0),
        memory_bytes: get(map, "memory", 1.0),
        pods: get(map, "pods", 1.0),
    }
}

/// Whether `name` is an extended resource (a device plugin's, such as
/// `gpu.intel.com/i915`): domain-prefixed and outside `kubernetes.io/`.
pub fn is_extended_resource(name: &str) -> bool {
    name.contains('/') && !name.starts_with("kubernetes.io/") && !name.starts_with("requests.")
}

fn extended(map: &BTreeMap<String, Quantity>) -> BTreeMap<String, i64> {
    map.iter()
        .filter(|(k, _)| is_extended_resource(k))
        .filter_map(|(k, q)| parse_quantity(&q.0, 1.0).map(|v| (k.clone(), v)))
        .collect()
}

/// A node's allocatable extended resources (0 while their device plugin has
/// not registered them, e.g. just after boot).
pub fn node_extended(node: &Node) -> BTreeMap<String, i64> {
    node.status
        .as_ref()
        .and_then(|s| s.allocatable.as_ref())
        .map(extended)
        .unwrap_or_default()
}

/// A pod's extended resource requests: per container its requests, or its
/// limits where no request is given (for extended resources they must be
/// equal); max(sum(containers), max(init containers)).
pub fn pod_extended_requests(pod: &Pod) -> BTreeMap<String, i64> {
    let Some(spec) = pod.spec.as_ref() else {
        return BTreeMap::new();
    };
    let of = |c: &k8s_openapi::api::core::v1::Container| {
        let r = c.resources.as_ref();
        let mut out = r.and_then(|r| r.limits.as_ref()).map(extended).unwrap_or_default();
        out.extend(r.and_then(|r| r.requests.as_ref()).map(extended).unwrap_or_default());
        out
    };
    let mut sum: BTreeMap<String, i64> = BTreeMap::new();
    for c in &spec.containers {
        for (k, v) in of(c) {
            *sum.entry(k).or_default() += v;
        }
    }
    let mut sidecars: BTreeMap<String, i64> = BTreeMap::new();
    let mut init_peak: BTreeMap<String, i64> = BTreeMap::new();
    for c in spec.init_containers.iter().flatten() {
        let own = of(c);
        if is_sidecar(c) {
            for (k, v) in own {
                *sum.entry(k.clone()).or_default() += v;
                *sidecars.entry(k).or_default() += v;
            }
        } else {
            for (k, v) in own {
                let needed = v + sidecars.get(&k).copied().unwrap_or_default();
                let e = init_peak.entry(k).or_default();
                *e = (*e).max(needed);
            }
        }
    }
    for (k, v) in init_peak {
        let e = sum.entry(k).or_default();
        *e = (*e).max(v);
    }
    sum.retain(|_, v| *v > 0);
    sum
}

/// Allocatable resources of a node (falls back to capacity).
pub fn node_allocatable(node: &Node) -> ResourceAmounts {
    let status = node.status.as_ref();
    status
        .and_then(|s| s.allocatable.as_ref().or(s.capacity.as_ref()))
        .map(amounts)
        .unwrap_or_default()
}

/// Whether an init container is a sidecar (`restartPolicy: Always`): it keeps
/// running next to the containers, so its requests add to theirs.
fn is_sidecar(c: &k8s_openapi::api::core::v1::Container) -> bool {
    c.restart_policy.as_deref() == Some("Always")
}

/// Effective resource request of a pod as seen by the scheduler:
/// max(sum(containers) + sum(sidecars), max(init containers)) + overhead, where
/// an init container counts together with the sidecars started before it.
/// Counts as one pod.
pub fn pod_requests(pod: &Pod) -> ResourceAmounts {
    let Some(spec) = pod.spec.as_ref() else {
        return ResourceAmounts {
            pods: 1,
            ..Default::default()
        };
    };
    let req = |c: &k8s_openapi::api::core::v1::Container| {
        c.resources
            .as_ref()
            .and_then(|r| r.requests.as_ref())
            .map(amounts)
            .unwrap_or_default()
    };
    let mut sum = ResourceAmounts::default();
    for c in &spec.containers {
        let r = req(c);
        sum.cpu_millis += r.cpu_millis;
        sum.memory_bytes += r.memory_bytes;
    }
    let mut sidecars = ResourceAmounts::default();
    let mut init_peak = ResourceAmounts::default();
    for c in spec.init_containers.iter().flatten() {
        let r = req(c);
        if is_sidecar(c) {
            sidecars.cpu_millis += r.cpu_millis;
            sidecars.memory_bytes += r.memory_bytes;
        } else {
            init_peak.cpu_millis = init_peak.cpu_millis.max(sidecars.cpu_millis + r.cpu_millis);
            init_peak.memory_bytes = init_peak.memory_bytes.max(sidecars.memory_bytes + r.memory_bytes);
        }
    }
    sum.cpu_millis = (sum.cpu_millis + sidecars.cpu_millis).max(init_peak.cpu_millis);
    sum.memory_bytes = (sum.memory_bytes + sidecars.memory_bytes).max(init_peak.memory_bytes);
    if let Some(overhead) = spec.overhead.as_ref() {
        let o = amounts(overhead);
        sum.cpu_millis += o.cpu_millis;
        sum.memory_bytes += o.memory_bytes;
    }
    sum.pods = 1;
    sum
}

impl ResourceAmounts {
    pub fn add(&mut self, o: &ResourceAmounts) {
        self.cpu_millis += o.cpu_millis;
        self.memory_bytes += o.memory_bytes;
        self.pods += o.pods;
    }

    /// Whether `req` fits in `self` (treated as free capacity).
    pub fn fits(&self, req: &ResourceAmounts) -> bool {
        req.cpu_millis <= self.cpu_millis && req.memory_bytes <= self.memory_bytes && req.pods <= self.pods
    }

    pub fn minus(&self, o: &ResourceAmounts) -> ResourceAmounts {
        ResourceAmounts {
            cpu_millis: self.cpu_millis - o.cpu_millis,
            memory_bytes: self.memory_bytes - o.memory_bytes,
            pods: self.pods - o.pods,
        }
    }

    /// max(cpu, memory) utilization of `used` against `self`, as a percentage.
    pub fn utilization_percent(&self, used: &ResourceAmounts) -> f64 {
        let ratio = |u: i64, t: i64| if t > 0 { u as f64 / t as f64 } else { 0.0 };
        100.0 * ratio(used.cpu_millis, self.cpu_millis).max(ratio(used.memory_bytes, self.memory_bytes))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_quantities() {
        assert_eq!(parse_quantity("100m", 1000.0), Some(100));
        assert_eq!(parse_quantity("2", 1000.0), Some(2000));
        assert_eq!(parse_quantity("1.5", 1000.0), Some(1500));
        assert_eq!(parse_quantity("128Mi", 1.0), Some(134217728));
        assert_eq!(parse_quantity("1G", 1.0), Some(1_000_000_000));
        assert_eq!(parse_quantity("1e3", 1.0), Some(1000));
        assert_eq!(parse_quantity("250000n", 1000.0), Some(1));
        assert_eq!(parse_quantity("16Gi", 1.0), Some(17179869184));
        assert_eq!(parse_quantity("110", 1.0), Some(110));
        assert_eq!(parse_quantity("abc", 1.0), None);
    }

    #[test]
    fn pod_requests_use_init_container_max() {
        let pod: Pod = serde_json::from_value(serde_json::json!({
            "metadata": {"name": "p"},
            "spec": {
                "containers": [
                    {"name": "a", "resources": {"requests": {"cpu": "100m", "memory": "64Mi"}}},
                    {"name": "b", "resources": {"requests": {"cpu": "200m"}}}
                ],
                "initContainers": [
                    {"name": "i", "resources": {"requests": {"cpu": "1", "memory": "32Mi"}}}
                ]
            }
        }))
        .unwrap();
        let r = pod_requests(&pod);
        assert_eq!(r.cpu_millis, 1000);
        assert_eq!(r.memory_bytes, 64 * 1024 * 1024);
        assert_eq!(r.pods, 1);
    }

    #[test]
    fn pod_requests_add_sidecars() {
        let gpu = "example.com/gpu";
        let pod: Pod = serde_json::from_value(serde_json::json!({
            "spec": {
                "containers": [
                    {"name": "a", "resources": {"requests": {"cpu": "500m", "memory": "2Gi"}, "limits": {gpu: "1"}}}
                ],
                "initContainers": [
                    {"name": "early", "resources": {"requests": {"cpu": "600m"}}},
                    {"name": "sidecar", "restartPolicy": "Always",
                     "resources": {"requests": {"cpu": "200m", "memory": "1Gi"}, "limits": {gpu: "1"}}},
                    {"name": "late", "resources": {"requests": {"cpu": "800m", "memory": "512Mi"}}}
                ]
            }
        }))
        .unwrap();
        let r = pod_requests(&pod);
        // The late init container runs next to the sidecar: 200m + 800m.
        assert_eq!(r.cpu_millis, 1000);
        assert_eq!(r.memory_bytes, 3 * 1024 * 1024 * 1024);
        assert_eq!(pod_extended_requests(&pod).get(gpu), Some(&2));
    }

    #[test]
    fn extended_resources_of_pods_and_nodes() {
        let pod: Pod = serde_json::from_value(serde_json::json!({"spec": {"containers": [
            {"name": "runner", "resources": {"limits": {"gpu.intel.com/i915": "1", "cpu": "2"}}},
            {"name": "sidecar", "resources": {"requests": {"cpu": "100m"}}}
        ]}}))
        .unwrap();
        assert_eq!(
            pod_extended_requests(&pod),
            BTreeMap::from([("gpu.intel.com/i915".to_string(), 1)])
        );
        let node: Node = serde_json::from_value(serde_json::json!({"status": {"allocatable": {
            "cpu": "4", "gpu.intel.com/i915": "0", "hugepages-2Mi": "0", "devices.kubevirt.io/kvm": "1k"
        }}}))
        .unwrap();
        assert_eq!(
            node_extended(&node),
            BTreeMap::from([
                ("devices.kubevirt.io/kvm".to_string(), 1000),
                ("gpu.intel.com/i915".to_string(), 0)
            ])
        );
    }
}
