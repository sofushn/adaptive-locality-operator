"""Harness unit tests (standard library): python3 -m unittest discover experiments/tests"""
from __future__ import annotations

import json
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path
from types import SimpleNamespace

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from analysis.analyze import aggregate, byte_matrix, ejection_series, host_speed, network_rate, passes, slice_updates, summarize, throttled_share  # noqa: E402
from analysis.hypotheses import (AGES, evaluate, evaluate_targeted, excludes, h2, h4, h12, h13, h18, h22, h23, h24, h25, h26, h27, h28,  # noqa: E402
                                 h29, h30, h31, h32, h33, h34, h35, stable_recovery, verdict)
from tb.clock import summary as clock_summary  # noqa: E402
from tb.manifests import locality_config  # noqa: E402
from tb.netem import Netem  # noqa: E402
from tb.observe import cadvisor_usage, envoy_hosts, envoy_stats, parse_duration, parse_nft_counters, split_json_stream  # noqa: E402
from tb.run import SuiteRunner, node_ready, phase_rates, plan, unsupported, unsupported_scenarios  # noqa: E402
from tb.stats import Call, backend_cost, backend_intervals, percentile  # noqa: E402
from tb.topology import Topology, Worker  # noqa: E402
from tb.xds import weights  # noqa: E402

TOPOLOGY = Topology([Worker(f"node-{z}", f"zone-{z}", None, f"10.0.0.{i}", [f"10.42.{i}.0/24"], 3.0) for i, z in enumerate("abc", 1)])


class PlanTest(unittest.TestCase):
    def test_rotation_order_and_completeness(self):
        suite = {"repetitions": 3, "seed": 7, "scenarios": {"s1": {}, "s2": {}}, "configurations": ["x", "y"], "connection_modes": {"m": {}}}
        runs = plan(suite, TOPOLOGY)
        self.assertEqual(len(runs), 12)
        self.assertEqual(len({r.id for r in runs}), 12)
        self.assertEqual([TOPOLOGY.roles(r.busy_index)["busy"] for r in runs if r.repetition == 2], ["zone-b"] * 4)
        self.assertEqual([r.id for r in plan(suite, TOPOLOGY)], [r.id for r in runs], "seeded order must be reproducible")

    def test_a_round_is_the_repetition_run_alone(self):
        suite = {"repetitions": 1, "seed": 7, "scenarios": {"s1": {}, "s2": {}}, "configurations": ["x", "y"], "connection_modes": {"m": {}}}
        whole = plan({**suite, "repetitions": 4}, TOPOLOGY)
        for round in (1, 2, 4):
            self.assertEqual(plan(suite, TOPOLOGY, round), [r for r in whole if r.repetition == round])
        self.assertEqual({TOPOLOGY.roles(r.busy_index)["busy"] for r in plan(suite, TOPOLOGY, 4)}, {"zone-a"})

    def test_configurations_may_restrict_connection_modes(self):
        suite = {"repetitions": 1, "scenarios": {"s": {}}, "configurations": ["x", "y"], "connection_modes": {"reuse": {}, "bounded": {}},
                 "modes_by_configuration": {"y": ["bounded"]}}
        self.assertEqual(sorted(r.id for r in plan(suite, TOPOLOGY)), ["r1-s-x-bounded", "r1-s-x-reuse", "r1-s-y-bounded"])

    def test_a_matrix_runs_only_the_combinations_its_blocks_name(self):
        suite = {"repetitions": 1, "scenarios": {"s1": {}, "s2": {}}, "configurations": ["x", "y"], "connection_modes": {"reuse": {}, "bounded": {}},
                 "matrix": [{"scenarios": ["s1"], "configurations": ["x", "y"], "modes": ["bounded"]},
                            {"scenarios": ["s1", "s2"], "configurations": ["x"], "modes": ["bounded", "reuse"]}]}
        self.assertEqual(sorted(r.id for r in plan(suite, TOPOLOGY)),
                         ["r1-s1-x-bounded", "r1-s1-x-reuse", "r1-s1-y-bounded", "r1-s2-x-bounded", "r1-s2-x-reuse"])

    def test_the_metrics_server_period_replaces_only_its_argument(self):
        patches = []

        class Kube:
            args = ["--cert-dir=/tmp", "--metric-resolution=15s", "--secure-port=10250"]

            def json(self, *_):
                return {"spec": {"template": {"spec": {"containers": [{"args": list(self.args)}]}}}}

            def out(self, *args, **_):
                if "patch" in args:
                    patches.append(json.loads(args[-1]))
                    self.args = patches[-1][0]["value"]

            def run(self, *_, **__):
                samples = [{"metadata": {"name": w.name}, "window": "1m0.021s"} for w in TOPOLOGY.workers]
                return SimpleNamespace(returncode=0, stdout=json.dumps({"items": samples}))

            def wait_for(self, predicate, *_, **__):
                self.waited = predicate()
        runner = SimpleNamespace(kube=Kube(), topology=TOPOLOGY, progress=None)
        SuiteRunner.set_metric_resolution(runner, 60)
        self.assertEqual(patches, [[{"op": "replace", "path": "/spec/template/spec/containers/0/args",
                                     "value": ["--cert-dir=/tmp", "--secure-port=10250", "--metric-resolution=60s"]}]])
        self.assertTrue(runner.kube.waited, "samples with a 60 s window are the new period's")
        SuiteRunner.set_metric_resolution(runner, 60)
        self.assertEqual(len(patches), 1, "the period it already has needs no restart")

    def test_each_cluster_skips_the_configurations_it_cannot_run(self):
        configurations = ["default", "adaptive", "istio"]
        self.assertEqual(unsupported(configurations, "kube-proxy", istio=True), {})
        self.assertEqual(sorted(unsupported(configurations, "kube-proxy", istio=False)), ["istio"])
        self.assertEqual(sorted(unsupported(configurations, "other", istio=False)), ["adaptive", "default", "istio"])

    def test_zone_failure_needs_node_control(self):
        scenarios = {"balanced": {"phases": []}, "zone-failure": {"phases": [], "events": [{"action": "stop_nodes", "at": "x", "role": "other1"}]}}
        self.assertEqual(list(unsupported_scenarios(scenarios, None)), ["zone-failure"])
        self.assertEqual(unsupported_scenarios(scenarios, {"stop": [], "start": []}), {})

    def test_a_restarted_node_is_ready_only_without_failure_taints(self):
        def node(ready, *taints):
            return {"status": {"conditions": [{"type": "Ready", "status": ready}]}, "spec": {"taints": [{"key": k} for k in taints]}}
        self.assertTrue(node_ready(node("True")))
        self.assertFalse(node_ready(node("Unknown", "node.kubernetes.io/unreachable")))
        self.assertFalse(node_ready(node("True", "node.kubernetes.io/unreachable")))

    def test_roles_follow_busy_zone_cyclically(self):
        self.assertEqual(TOPOLOGY.roles(2), {"busy": "zone-c", "other1": "zone-a", "other2": "zone-b"})

    def test_rates_are_fractions_of_each_zone_capacity(self):
        rates = phase_rates({"load": {"busy": 1.2, "other": 0.15}}, TOPOLOGY.roles(0), {"zone-a": 100, "zone-b": 200, "zone-c": 300})
        self.assertEqual(rates, {"zone-a": 120.0, "zone-b": 30.0, "zone-c": 45.0})


class SuiteFilesTest(unittest.TestCase):
    ACTIONS = {"scale", "crash", "replace", "delay", "clear_delay", "capacity", "stop_nodes", "start_nodes"}

    def test_every_phase_loads_every_zone_and_events_are_valid(self):
        import json
        from tb.profile import CONFIGURATIONS
        for path in sorted((Path(__file__).resolve().parent.parent / "suites").glob("*.json")):
            suite = json.loads(path.read_text())
            self.assertFalse(set(suite["configurations"]) - set(CONFIGURATIONS), path.name)
            for name, scenario in suite["scenarios"].items():
                phases = {p["name"] for p in scenario["phases"]}
                self.assertEqual(len(phases), len(scenario["phases"]), f"{path.name}/{name}: duplicate phase names")
                for phase in scenario["phases"]:
                    rates = phase_rates(phase, TOPOLOGY.roles(0), {z: 100 for z in TOPOLOGY.zones})
                    self.assertEqual(sorted(rates), TOPOLOGY.zones, f"{path.name}/{name}/{phase['name']}")
                for event in scenario.get("events", []):
                    self.assertIn(event["action"], self.ACTIONS, f"{path.name}/{name}")
                    self.assertIn(event["at"], phases, f"{path.name}/{name}")

    def test_campaign_runs_all_16_scenarios_and_12_configurations_in_160_unique_runs(self):
        suite = json.loads((Path(__file__).resolve().parent.parent / "suites" / "campaign.json").read_text())
        for block in suite["matrix"]:
            self.assertNotIn("part", block, block["experiment"])
            self.assertLessEqual(set(block["scenarios"]), set(suite["scenarios"]), block["experiment"])
            self.assertLessEqual(set(block["configurations"]), set(suite["configurations"]), block["experiment"])
            self.assertLessEqual(set(block["modes"]), set(suite["connection_modes"]), block["experiment"])
        runs = plan(suite, TOPOLOGY, 1)
        self.assertEqual(len(runs), 160)
        self.assertEqual(len(suite["scenarios"]), 16)
        self.assertEqual({r.configuration for r in runs}, set(suite["configurations"]))
        self.assertEqual({r.scenario for r in runs}, set(suite["scenarios"]))

    def test_configurations_sharing_a_service_get_one_and_each_istio_one_its_ejection_limit(self):
        from tb.manifests import istio, services
        from tb.profile import CONFIGURATIONS
        names = [s["metadata"]["name"] for s in services()]
        self.assertEqual(sorted(names), sorted({c["service"] for c in CONFIGURATIONS.values()}))
        limits = {o["metadata"]["name"]: o["spec"]["trafficPolicy"]["outlierDetection"]["maxEjectionPercent"]
                  for o in istio(1500) if o["kind"] == "DestinationRule"}
        self.assertEqual(limits, {"exp-istio": 100, "exp-istio-eject10": 10, "exp-istio-eject34": 34, "exp-istio-eject67": 67})
        routed = sorted(o["metadata"]["name"] for o in istio(1500) if o["kind"] == "VirtualService")
        self.assertEqual(routed, ["exp-istio", "exp-istio-adaptive", "exp-istio-eject10", "exp-istio-eject34", "exp-istio-eject67"])

    def test_dev_suite_scenarios_match_campaign_with_shorter_phases_only(self):
        suites = Path(__file__).resolve().parent.parent / "suites"
        campaign, dev = (json.loads((suites / name).read_text()) for name in ("campaign.json", "dev.json"))
        self.assertLessEqual(set(dev["scenarios"]), set(campaign["scenarios"]))

        def without_seconds(scenarios):
            for scenario in scenarios.values():
                for phase in scenario["phases"]:
                    phase.pop("seconds")
            return scenarios
        self.assertEqual(without_seconds(dev["scenarios"]), without_seconds({n: s for n, s in campaign["scenarios"].items() if n in dev["scenarios"]}))


class XdsWeightsTest(unittest.TestCase):
    ZONES = ["zone-a", "zone-b", "zone-c"]

    def endpoints(self, hints, ready=(True, True, True)):
        return [{"zone": z, "pod": f"backend-{z}", "ready": r, "terminating": False, "hints": h}
                for z, h, r in zip(self.ZONES, hints, ready)]

    def test_local_hints_keep_every_zone_local(self):
        local = self.endpoints([["zone-a"], ["zone-b"], ["zone-c"]])
        self.assertEqual(weights(local, self.ZONES), {z: {z: 100} for z in self.ZONES})

    def test_expanded_zone_splits_evenly_like_kube_proxy(self):
        expanded = self.endpoints([["zone-a"], ["zone-a", "zone-b"], ["zone-c"]])
        self.assertEqual(weights(expanded, self.ZONES)["zone-a"], {"zone-a": 50, "zone-b": 50})

    def test_missing_hints_mean_all_ready_endpoints_with_shares_summing_to_100(self):
        unhinted = self.endpoints([["zone-a"], [], ["zone-c"]], ready=(True, True, True))
        self.assertEqual(weights(unhinted, self.ZONES)["zone-c"], {"zone-a": 34, "zone-b": 33, "zone-c": 33})

    def test_unready_local_endpoint_falls_back_to_the_others(self):
        lost = self.endpoints([["zone-a"], ["zone-b"], ["zone-c"]], ready=(False, True, True))
        self.assertEqual(weights(lost, self.ZONES)["zone-a"], {"zone-b": 50, "zone-c": 50})


class NetemTest(unittest.TestCase):
    def netem(self, root="qdisc noqueue 0: root refcnt 2"):
        commands = []

        class FakeKube:
            def exec(self, namespace, pod, command, check=True):
                script = command[-1]
                commands.append(script)
                if script.startswith("ip -o route get"):
                    return SimpleNamespace(stdout="10.0.0.2 dev eth0 src 10.0.0.1")
                if script.startswith("tc qdisc show"):
                    return SimpleNamespace(stdout=root)
                return SimpleNamespace(stdout="")

        netem = Netem.__new__(Netem)
        netem.kube, netem.topology, netem.interfaces = FakeKube(), TOPOLOGY, {}
        netem.tools = {w.name: f"tools-{w.name}" for w in TOPOLOGY.workers}
        return netem, commands

    def test_matrix_adds_symmetric_extra_to_baseline(self):
        netem, _ = self.netem()
        matrix = netem.matrix(1.0, {frozenset(("zone-a", "zone-b")): 20.0})
        self.assertEqual(matrix[("zone-a", "zone-b")], 21.0)
        self.assertEqual(matrix[("zone-b", "zone-a")], 21.0)
        self.assertEqual(matrix[("zone-a", "zone-c")], 1.0)

    def test_one_band_per_delay_and_filters_for_node_and_pod_cidr(self):
        netem, commands = self.netem()
        netem.apply_node("node-a", {"node-b": 21.0, "node-c": 1.0})
        script = commands[-1]
        self.assertIn("prio bands 5", script)
        self.assertIn("parent 1:4 handle 40: netem delay 1.0ms", script)
        self.assertIn("parent 1:5 handle 50: netem delay 21.0ms", script)
        self.assertIn("match ip dst 10.0.0.2/32 flowid 1:5", script)
        self.assertIn("match ip dst 10.42.2.0/24 flowid 1:5", script)
        self.assertIn("match ip dst 10.0.0.3/32 flowid 1:4", script)

    def test_refuses_unknown_root_qdisc(self):
        netem, _ = self.netem(root="qdisc htb 1: root refcnt 2")
        with self.assertRaises(RuntimeError):
            netem.apply_node("node-a", {"node-b": 1.0})

    def test_clearing_removes_only_the_experiment_qdisc(self):
        netem, commands = self.netem(root="qdisc prio 1: root refcnt 2 bands 4")
        netem.apply_node("node-a", {"node-b": 0.0, "node-c": 0.0})
        self.assertEqual(commands[-1], "tc qdisc del dev eth0 root")


class AnalysisTest(unittest.TestCase):
    def call(self, latency, zone="zone-a", err="", dropped=False):
        return Call("zone-a", "p", 0, 0, latency, 0 if err or dropped else 200, "b", "" if err or dropped else zone, err, False, dropped)

    def test_failures_stay_in_the_denominator(self):
        calls = [self.call(10), self.call(20, zone="zone-b"), self.call(0, err="timeout"), self.call(0, dropped=True)]
        s = summarize(calls, 1.0, 15)
        self.assertEqual((s["success"], s["timely_success"], s["cross_zone"]), (0.5, 0.25, 0.5))
        self.assertEqual(s["errors"], {"timeout": 1, "dropped": 1})

    def test_mean_latency_covers_only_successful_calls(self):
        calls = [self.call(10), self.call(20), self.call(60, zone="zone-b"), self.call(2000, err="timeout")]
        self.assertEqual(summarize(calls, 1.0, 100)["mean_ms"], 30)
        self.assertIsNone(summarize([self.call(2000, err="timeout")], 1.0, 100)["mean_ms"])

    def test_offered_load_timeouts_and_endpoint_imbalance(self):
        calls = [self.call(10)] * 3 + [Call("zone-a", "p", 0, 0, 10, 200, "c", "zone-b", "", False, False),
                                       self.call(2000, err="timeout"), self.call(0, dropped=True)]
        s = summarize(calls, 2.0, 100)
        self.assertEqual((s["offered_rps"], s["throughput_rps"], s["timeout_rate"]), (3.0, 2.0, 1 / 6))
        self.assertEqual(s["endpoints"], {"b": 3, "c": 1})
        self.assertAlmostEqual(s["endpoint_cv"], 0.5)
        self.assertIsNone(summarize([self.call(10)], 1.0, 100)["endpoint_cv"])

    def test_zone_matrix_follows_roles_across_rotated_repetitions(self):
        def run(busy, other1, rep):
            # The busy source sends one call home, one to other1, and one fails.
            calls = [Call(busy, "p", 0, 0, 10, 200, "b", busy, "", False, False),
                     Call(busy, "p", 0, 0, 10, 200, "b", other1, "", False, False), self.call(0, err="timeout")]
            calls[2].source = busy
            zones = {z: summarize([c for c in calls if c.source == z], 1.0, 100) for z in ("zone-a", "zone-b")}
            phase = {"measure": True, "slo_pass": False, "all": summarize(calls, 1.0, 100), "zones": zones, "node_cpu_cores": {}}
            return {"scenario": "s", "configuration": "c", "mode": "m", "repetition": rep, "roles": {"busy": busy, "other1": other1},
                    "phases": {"p": phase}, "dynamics": {}}
        m = aggregate([run("zone-a", "zone-b", 1), run("zone-b", "zone-a", 2)])[0]["metrics"]
        self.assertEqual([m[k][0] for k in ("from_busy_to_busy", "from_busy_to_other1", "from_busy_failed")], [1 / 3] * 3)
        self.assertEqual(m["from_other1_failed"], (None, None, None))

    def test_slo_requires_success_and_latency(self):
        objectives = {"success": 0.99, "latency_limit_ms": 100}
        self.assertTrue(passes(summarize([self.call(50)] * 100, 1, 100), objectives))
        self.assertFalse(passes(summarize([self.call(50)] * 99 + [self.call(0, err="timeout")] * 2, 1, 100), objectives))
        self.assertFalse(passes(summarize([self.call(150)] * 100, 1, 100), objectives))

    def test_nearest_rank_percentile(self):
        self.assertEqual(percentile(list(range(1, 101)), 95), 95)
        self.assertIsNone(percentile([], 50))

    def test_fallback_states_do_not_exclude_a_zone(self):
        self.assertTrue(excludes("zone-a,zone-c", "zone-b"))
        self.assertFalse(excludes("*", "zone-b"))
        self.assertFalse(excludes("none", "zone-b"))


class ObservationTest(unittest.TestCase):
    CADVISOR = "\n".join([
        "# TYPE container_cpu_cfs_periods_total counter",
        'container_cpu_usage_seconds_total{container="loadgen",id="/a",namespace="thesis-exp",pod="caller-zone-a"} 12.5 1700000000000',
        'container_cpu_cfs_periods_total{container="loadgen",id="/a",namespace="thesis-exp",pod="caller-zone-a"} 100 1700000000000',
        'container_cpu_cfs_throttled_periods_total{container="loadgen",id="/a",namespace="thesis-exp",pod="caller-zone-a"} 7',
        # Network is per Pod sandbox: two cgroups report it; the larger one is kept, not the sum.
        'container_network_receive_bytes_total{container="",id="/p",interface="eth0",namespace="thesis-system",pod="op"} 500',
        'container_network_transmit_bytes_total{container="",id="/p",interface="eth0",namespace="thesis-system",pod="op"} 300',
        'container_network_receive_bytes_total{container="",id="/p/c",interface="eth0",namespace="thesis-system",pod="op"} 10',
        'container_network_receive_bytes_total{container="",id="/x",interface="eth0",namespace="elsewhere",pod="x"} 1'])

    def test_envoy_hosts_of_one_service_and_metrics_api_windows(self):
        cluster = "exp-istio.thesis-exp.svc.cluster.local"
        text = "\n".join([
            f"outbound|80||{cluster}::observability_name::outbound|80||{cluster}",
            f"outbound|80||{cluster}::default_priority::max_connections::4294967295",
            f"outbound|80||{cluster}::10.42.1.7:8080::rq_error::12",
            f"outbound|80||{cluster}::10.42.1.7:8080::health_flags::/failed_outlier_check",
            f"outbound|80||{cluster}::10.42.2.9:8080::health_flags::healthy",
            "outbound|80||exp-istio-adaptive.thesis-exp.svc.cluster.local::10.42.1.7:8080::rq_error::99"])
        self.assertEqual(envoy_hosts(text, cluster), {"10.42.1.7:8080": {"rq_error": 12, "health_flags": "/failed_outlier_check"},
                                                      "10.42.2.9:8080": {"health_flags": "healthy"}})
        self.assertEqual(envoy_stats(f"cluster.outbound|80||{cluster}.outlier_detection.ejections_active: 1\nx.rq_time: P0(nan,0) P25(nan,1)\n"),
                         {f"cluster.outbound|80||{cluster}.outlier_detection.ejections_active": 1})
        # The Metrics API writes a 60 s window as a Go duration with minutes.
        self.assertEqual([parse_duration(v) for v in ("15.012s", "1m0.5s", "30s")], [15.012, 60.5, 30.0])

    def test_a_connection_is_the_calls_on_a_port_from_one_that_did_not_reuse(self):
        from analysis.manipulation_check import connection_lifetimes
        calls = [(0, 5, 1, False), (900, 905, 1, True), (1000, 1005, 1, False), (1500, 1510, 1, True), (0, 4, 2, False), (50, 60, 0, False)]
        self.assertEqual(sorted(connection_lifetimes(calls)), [0.004, 0.51, 0.905])

    def test_cadvisor_keeps_throttling_and_one_network_series_per_pod(self):
        self.assertEqual(cadvisor_usage(self.CADVISOR, ("thesis-exp", "thesis-system")), {
            "thesis-exp/caller-zone-a": {"containers": {"loadgen": {"cpu_seconds": 12.5, "cpu_ms": 1700000000000, "periods": 100,
                                                                    "throttled_periods": 7}}},
            "thesis-system/op": {"containers": {}, "network": {"rx_bytes": 500, "tx_bytes": 300}}})

    def test_watch_stream_split_keeps_the_incomplete_rest(self):
        self.assertEqual(split_json_stream('{"a": 1}\n{\n "b": 2\n}\n{"c"'), ([{"a": 1}, {"b": 2}], '{"c"'))

    def test_throttling_and_control_traffic_from_counter_deltas(self):
        def reading(t, periods, throttled, network):
            return {"local_ms": t, "cadvisor": {"node": {
                "thesis-exp/caller-zone-a": {"containers": {"loadgen": {"periods": periods, "throttled_periods": throttled}}},
                "thesis-system/op-1": {"containers": {}, "network": {"rx_bytes": network, "tx_bytes": 0}}}}}
        counters = [reading(0, 0, 0, 0), reading(10_000, 100, 10, 1000), reading(20_000, 300, 10, 3000)]
        self.assertEqual(throttled_share(counters, 0, "thesis-exp/caller-zone-a", "loadgen", 10_000, 20_000), 0.0)
        self.assertEqual(throttled_share(counters, 0, "thesis-exp/caller-zone-a", "loadgen", 0, 20_000), 10 / 300)
        self.assertIsNone(throttled_share(counters, 0, "thesis-exp/caller-zone-a", "loadgen", 0, 5_000))
        self.assertEqual(network_rate(counters, "thesis-system/op"), 150.0)

    def test_backend_cost_per_call_each_pod_answered(self):
        def reading(t, pods, stamp=None):
            return {"local_ms": t, "cadvisor": {"node": {f"thesis-exp/backend-zone-a-{p}": {"containers": {"backend": {
                "cpu_seconds": s, **({"cpu_ms": stamp} if stamp is not None else {})}}} for p, s in pods.items()}}}

        def call(t, pod="x", zone="zone-a", err=""):
            return Call("zone-b", "p", 0, t, 10, 0 if err else 200, f"backend-zone-a-{pod}", "" if err else zone, err, False, False)
        prefix = "thesis-exp/backend-zone-a-"
        # 4 s of CPU over 10 s; 200 calls answered by the Pod inside its
        # samples, plus failed ones and ones outside the samples.
        counters = [reading(0, {"x": 1.0}), reading(5_000, {"x": 3.0}), reading(10_000, {"x": 5.0})]
        calls = [call(50 * i) for i in range(200)] + [call(200, err="timeout"), call(10_500)]
        self.assertEqual(backend_cost(counters, 0, calls, "zone-a", prefix, 0, 10_000), {"ms_per_call": 20.0, "cores": 0.4})
        # A Pod replaced mid-interval adds only its own CPU time and calls:
        # x does 2 s for 100 calls, y 2 s for 100 calls over its own span.
        replaced = [reading(0, {"x": 1.0}), reading(5_000, {"x": 3.0, "y": 0.0}), reading(10_000, {"y": 2.0})]
        handover = [call(50 * i, "x") for i in range(100)] + [call(5_000 + 50 * i, "y") for i in range(100)]
        self.assertEqual(backend_cost(replaced, 0, handover, "zone-a", prefix, 0, 10_000)["ms_per_call"], 20.0)
        self.assertIsNone(backend_cost(counters, 0, calls, "zone-a", prefix, 0, 4_000), "one sample")
        self.assertIsNone(backend_cost(counters, 0, [call(100, zone="zone-b", pod="z")], "zone-a", prefix, 0, 10_000), "no answered calls")
        # cAdvisor's sample time, not the reading's, bounds the interval: the
        # same two samples read 3 s late cover 0-10 s.
        stamped = [reading(3_000, {"x": 1.0}, stamp=0), reading(13_000, {"x": 5.0}, stamp=10_000)]
        self.assertEqual(backend_cost(stamped, 0, calls, "zone-a", prefix, 0, 10_000), {"ms_per_call": 20.0, "cores": 0.4})

    def test_host_speed_from_clean_intervals_only(self):
        def interval(t, cores, ms, failed=0):
            return {"start_ms": t, "end_ms": t + 10_000, "cores": cores, "ms_per_call": ms, "failed": failed}
        # Reference 12 ms: 12 and 13.33 ms are speeds 1.0 and 0.9; a saturated
        # interval (failures) and an idle or nearly saturated one do not count.
        intervals = [interval(0, 2.0, 12.0), interval(10_000, 2.0, 13.333333), interval(20_000, 2.0, 12.0),
                     interval(30_000, 3.9, 40.0, failed=50), interval(40_000, 0.5, 30.0), interval(50_000, 3.6, 30.0)]
        self.assertAlmostEqual(host_speed(intervals, 12.0, 4.0, [], "zone-a"), 1.0)
        self.assertIsNone(host_speed(intervals[3:], 12.0, 4.0, [], "zone-a"))
        self.assertIsNone(host_speed(intervals, None, 4.0, [], "zone-a"), "no calibrated reference")
        # A capacity event doubles the work from the end of its rollout; the
        # interval across the rollout is left out.
        doubled = [interval(0, 2.0, 12.0), interval(10_000, 2.0, 18.0), interval(20_000, 2.0, 24.0), interval(30_000, 2.0, 24.0)]
        events = [{"action": "capacity", "zone": "zone-a", "work_factor": 2, "begin_ms": 12_000, "end_ms": 15_000}]
        self.assertAlmostEqual(host_speed(doubled, 12.0, 4.0, events, "zone-a"), 1.0)
        # Another zone's event does not apply: all four intervals, median of 1, 2/3, 1/2, 1/2.
        self.assertAlmostEqual(host_speed(doubled, 12.0, 4.0, events, "zone-b"), 7 / 12)

    def test_backend_intervals_between_samples_count_failures_anywhere(self):
        def reading(t, cpu):
            return {"local_ms": t, "cadvisor": {"node": {"thesis-exp/backend-zone-a-x": {"containers": {"backend": {"cpu_seconds": cpu, "cpu_ms": t}}}}}}

        def call(t, zone="zone-a", err=""):
            return Call("zone-b", "p", 0, t, 10, 0 if err else 200, "backend-zone-a-x", "" if err else zone, err, False, False)
        # The same sample read twice is one sample.
        counters = [reading(0, 0.0), reading(10_000, 1.0), reading(10_000, 1.0), reading(20_000, 3.0)]
        calls = [call(100 * i) for i in range(200)] + [call(15_000, err="timeout")]
        self.assertEqual(backend_intervals(counters, 0, calls, "zone-a", "thesis-exp/backend-zone-a-", 0, 20_000), [
            {"start_ms": 0, "end_ms": 10_000, "cores": 0.1, "ms_per_call": 1000 / 101, "failed": 0},
            {"start_ms": 10_000, "end_ms": 20_000, "cores": 0.2, "ms_per_call": 2000 / 100, "failed": 1}])

    def test_nft_counters_by_rule_comment(self):
        text = """table inet exp_bytes {
\tchain in {
\t\tiifname "eth0" ip saddr 10.42.1.1 counter packets 0 bytes 0 return comment "in:node"
\t\tiifname "eth0" ip saddr { 10.42.1.0/24 } counter packets 151 bytes 10852 return comment "in:zone-a"
\t}
}"""
        self.assertEqual(parse_nft_counters(text), {"in:node": [0, 0], "in:zone-a": [151, 10852]})

    def test_byte_matrix_from_counter_changes_inside_the_phase(self):
        def reading(t, pods):
            return {"local_ms": t, "bytes": {name: {"uid": uid, "zone": zone, "counters": {k: [0, v] for k, v in counters.items()}}
                                             for name, (uid, zone, counters) in pods.items()}}
        a0 = {"in:zone-a": 100, "out:zone-a": 100, "in:zone-b": 0, "out:zone-b": 0, "in:node": 0}
        a1 = {"in:zone-a": 400, "out:zone-a": 700, "in:zone-b": 100, "out:zone-b": 300, "in:node": 50}
        counters = [reading(0, {"backend-a": ("u1", "zone-a", a0)}),
                    reading(10, {"backend-a": ("u1", "zone-a", a1), "backend-b": ("u2", "zone-b", {"in:zone-a": 10})}),
                    reading(20, {"backend-a": ("u1", "zone-a", a1), "backend-b": ("u2", "zone-b", {"in:zone-a": 110})}),
                    # A reading after the phase does not count.
                    reading(40, {"backend-a": ("u1", "zone-a", {"in:zone-a": 9999})})]
        result = byte_matrix(counters, 0, 0, 30)
        self.assertEqual(result["matrix"], {"zone-a": {"zone-a": {"request": 300, "response": 600}, "zone-b": {"request": 100, "response": 0}},
                                            "zone-b": {"zone-a": {"request": 100, "response": 300}}})
        self.assertEqual(result["unclassified"], 50)
        self.assertEqual(result["cross_zone_by_caller"], {"zone-a": 100 / 1000, "zone-b": 1.0})
        self.assertEqual(result["cross_zone"], 500 / 1400)
        self.assertIsNone(byte_matrix(counters, 0, 50, 60))

    def test_slice_updates_skip_baselines_and_relists_and_separate_hint_only_changes(self):
        def event(t, kind, version, hints, ready=True):
            return {"local_ms": t, "type": kind, "name": "s1", "resourceVersion": version,
                    "endpoints": [{"zone": "zone-a", "pod": "p", "ready": ready, "terminating": None, "hints": hints}]}
        events = [event(0, "ADDED", "1", []), event(5, "MODIFIED", "2", ["zone-a"]), event(9, "MODIFIED", "3", ["zone-a"], ready=False),
                  {"local_ms": 10, "restart": True}, event(11, "ADDED", "3", ["zone-a"], ready=False)]
        self.assertEqual(slice_updates(events, 100), [(105, True), (109, False)])


ROLES = {"busy": "zone-a", "other1": "zone-b", "other2": "zone-c"}


def run_metrics(scenario, configuration, phases, eligible=(), repetition=1, mode="bounded"):
    """A minimal analysed run: phases as (name, seconds, passes); the eligible
    series is the busy zone's, in seconds since the run started."""
    result, start = {}, 0
    for name, seconds, ok in phases:
        zone = {"cross_zone": 0.0, "success": 1.0, "p95_ms": 10.0}
        result[name] = {"start_s": start, "seconds": seconds, "slo_pass": ok, "all": zone, "zones": {z: zone for z in ROLES.values()}}
        start += seconds
    return {"scenario": scenario, "configuration": configuration, "mode": mode, "repetition": repetition, "roles": ROLES,
            "phases": result, "dynamics": {}, "eligible": list(eligible), "events": [],
            "overhead": {"operator_cpu_cores": None, "probe_cpu_cores": None, "istio_cpu_cores": None}}


class ScenarioHypothesesTest(unittest.TestCase):
    RAMP = [("warmup", 60, True)] + [(f"ramp-{n}", 60, True) for n in (60, 75, 90)]

    def ramp(self, configuration, high_passes, eligible=()):
        return run_metrics("ramp", configuration, self.RAMP + [("ramp-105", 60, high_passes), ("ramp-120", 60, high_passes)], eligible)

    def test_ramp_needs_expansion_before_the_105_percent_step(self):
        prefer = self.ramp("prefer-zone", False)
        early = self.ramp("adaptive", True, [(0, "zone-a"), (200, "zone-a,zone-c")])
        late = self.ramp("adaptive", True, [(0, "zone-a"), (250, "zone-a,zone-c")])
        self.assertEqual(h13([early, prefer], "bounded")[0], "supported")
        self.assertEqual(h13([late, prefer], "bounded")[0], "not supported")

    def test_remote_loaded_must_exclude_the_loaded_zone_after_60_seconds(self):
        phases = [("warmup", 60, True), ("before", 90, True), ("loaded", 240, True)]
        idle = run_metrics("remote-loaded", "adaptive", phases, [(0, "zone-a"), (170, "zone-a,zone-c")])
        loaded = run_metrics("remote-loaded", "adaptive", phases, [(0, "zone-a"), (170, "zone-a,zone-b")], repetition=2)
        self.assertEqual(h2([idle], "bounded")[0], "supported")
        self.assertEqual(h2([idle, loaded], "bounded")[0], "mixed")

    def test_delay_steps_keeps_other1_at_4_ms_and_leaves_it_by_the_end_of_8_ms(self):
        phases = [("warmup", 60, True), ("before", 90, True), ("rtt-4", 120, True), ("rtt-8", 120, True), ("rtt-16", 120, True)]
        expanded = [(0, "zone-a"), (35, "zone-a,zone-b")]
        switched = run_metrics("delay-steps", "adaptive", phases, expanded + [(343, "zone-a,zone-c")])
        early = run_metrics("delay-steps", "adaptive", phases, expanded + [(200, "zone-a,zone-c")], repetition=2)
        late = run_metrics("delay-steps", "adaptive", phases, expanded + [(420, "zone-a,zone-c")], repetition=3)
        self.assertEqual(h4([switched], "bounded")[0], "supported")
        self.assertEqual(h4([early], "bounded")[0], "not supported")
        self.assertEqual(h4([late], "bounded")[0], "not supported")
        self.assertEqual(h4([switched, switched | {"repetition": 2}, late], "bounded")[0], "supported")

    def test_one_rule_gives_every_verdict_from_the_rounds_in_which_the_condition_held(self):
        rounds = lambda held: [True] * held + [False] * (9 - held)
        self.assertEqual([verdict(rounds(n)) for n in (9, 6, 5, 3, 2, 0)],
                         ["supported", "supported", "mixed", "mixed", "not supported", "not supported"])
        self.assertEqual(verdict([]), "no data")

    def transition(self, configuration, repetition, passes, cross_zone=0.0, recovery=None):
        run = run_metrics("transition", configuration, [("warmup", 60, True), ("before", 90, True), ("uneven", 240, passes)], repetition=repetition)
        run["phases"]["uneven"]["all"] = {"cross_zone": cross_zone, "success": 1.0, "p95_ms": 10.0}
        run["dynamics"] = {"uneven": {"slo_recovery_s": recovery}}
        return run

    def test_a_comparison_is_judged_inside_one_round(self):
        # Round 1 has the three results the condition names; in round 2 they
        # exist, but spread over the configurations the wrong way round.
        runs = [self.transition("adaptive", 1, True, 0.3), self.transition("prefer-zone", 1, False), self.transition("default", 1, True, 0.6),
                self.transition("adaptive", 2, False, 0.3), self.transition("prefer-zone", 2, True), self.transition("default", 2, True, 0.6)]
        self.assertEqual(h12(runs[:3], "bounded")[0], "supported")
        outcome, evidence = h12(runs, "bounded")
        self.assertEqual(outcome, "mixed")
        self.assertTrue(evidence.startswith("held in 1/2 rounds"))
        self.assertEqual(h12(runs[:2], "bounded")[0], "no data")

    def test_a_run_that_never_recovers_counts_as_the_phase_length(self):
        sooner = [self.transition("istio", 1, True, recovery=30), self.transition("adaptive", 1, True, recovery=None)]
        later = [self.transition("istio", 2, True, recovery=None), self.transition("adaptive", 2, True, recovery=200)]
        self.assertEqual(h18(sooner, "bounded")[0], "supported")
        self.assertEqual(h18(later, "bounded")[0], "not supported")
        self.assertEqual(h18(sooner + later, "bounded")[0], "mixed")

    def test_evaluator_runs_on_a_partial_suite(self):
        with tempfile.TemporaryDirectory() as directory:
            for i, run in enumerate([self.ramp("adaptive", True, [(0, "zone-a"), (200, "zone-a,zone-c")]), self.ramp("prefer-zone", False)]):
                (Path(directory) / str(i)).mkdir()
                (Path(directory) / str(i) / "metrics.json").write_text(json.dumps(run))
            script = Path(__file__).resolve().parent.parent / "analysis" / "hypotheses.py"
            subprocess.run([sys.executable, str(script), directory], check=True, capture_output=True)
            rows = json.loads((Path(directory) / "hypotheses.json").read_text())
            verdicts = {r["id"]: r["verdict"] for r in rows}
        self.assertEqual(verdicts["H13"], "supported")
        self.assertEqual(verdicts["H12"], "no data")
        self.assertEqual(sorted({r["id"] for r in rows}, key=lambda x: int(x[1:])), [f"H{n}" for n in range(1, 36)])
        self.assertTrue(all("verdict_after_reaction" in r and "verdict_steady_hosts" in r for r in rows))


class TargetedHypothesesTest(unittest.TestCase):
    """H22-H35 on small runs whose outcome is known. STEP starts step/uneven
    at 100 s and step/after at 340 s."""
    STEP = [("before", 100, True), ("uneven", 240, False), ("after", 300, True)]
    EXPANDED, LOCAL = "Expanded:zone-b", "Local:zone-a"

    def run_of(self, scenario, configuration, phases, mode="bounded", decisions=(), cross=lambda t: 0.0, passes=lambda t: True, window=10, **extra):
        run = run_metrics(scenario, configuration, phases, mode=mode, **{k: extra.pop(k) for k in ("eligible", "repetition") if k in extra})
        for p in run["phases"].values():
            p["after_reaction"] = {"slo_pass": extra.get("late_pass", True)}
        end = sum(seconds for _, seconds, _ in phases)
        run["series"] = [{"t": t, "pass": passes(t), "zones": {"zone-a": {"cross_zone": cross(t)}}} for t in range(0, end, window)]
        return {**run, "decisions": [(0, self.LOCAL), *decisions], "ejections": extra.get("ejections"), "dynamics": extra.get("dynamics", {})}

    def held(self, outcome):
        """The rounds in which the condition held, from the evidence."""
        return outcome[1].split(" rounds")[0] if outcome[1] else outcome[0]

    def test_h22_to_h24_compare_the_first_expansion_between_signal_periods(self):
        names = ("adaptive", "adaptive-p30", "adaptive-p60")

        def step(repetition, times, recovery=(40, 55, 85)):
            return [self.run_of("step", c, self.STEP, repetition=repetition, decisions=[(100 + t, self.EXPANDED)] if t is not None else [],
                                dynamics={"uneven": {"slo_recovery_s": r}}) for c, t, r in zip(names, times, recovery)]
        self.assertEqual(self.held(h22(step(1, (20, 35, 65)) + step(2, (20, 35, 35)) + step(3, (20, 35, None)), "bounded")), "held in 1/3")
        self.assertEqual(h22(step(1, (20, 35, 65))[:2], "bounded")[0], "no data", "a round without one of the three says nothing")
        self.assertEqual(self.held(h23(step(1, (20, 35, 65)) + step(2, (20, 35, 64)) + step(3, (20, 35, 65), (40, None, 85)), "bounded")), "held in 1/3")
        ramp = [("before", 100, True), ("ramp-60", 60, True), ("ramp-120", 60, True)]
        runs = [self.run_of("ramp", c, ramp, repetition=n, decisions=[(t, self.EXPANDED)])
                for n, times in enumerate([(50, 105), (110, 110), (110, 220)], 1) for c, t in zip(("adaptive", "adaptive-p60"), times)]
        self.assertEqual(self.held(h24(runs, "bounded")), "held in 1/3", "expanded before the ramp counts as 0, and after it as never")

    def test_h25_and_h26_bound_the_return_by_the_connection_age(self):
        back = [(150, self.EXPANDED), (350, self.LOCAL)]

        def step(repetition, lags, decisions=back):
            return [self.run_of("step", "adaptive", self.STEP, mode, decisions, lambda t, lag=lag: 0.5 if t < 350 + lag else 0.05, window=1, repetition=repetition)
                    for mode, lag in zip(AGES, lags)]
        self.assertEqual(self.held(h25(step(1, (11, 15, 30, 70)) + step(2, (5, 10, 25, 71)) + step(3, (5, 10, 10, 10)) + step(4, (5, 10, 25, 60), back[:1]))), "held in 1/4")
        phases = [("before", 100, True), ("outage", 120, True), ("restored", 300, True)]
        hints = [(0, "zone-a"), (100, "zone-b,zone-c"), (230, "zone-a")]

        def failure(repetition, lags, tail):
            return [self.run_of("failure", "adaptive", phases, mode, cross=lambda t, lag=lag: 0.9 if t < 230 + lag else 0.05, window=1, eligible=hints, repetition=repetition)
                    for mode, lag in zip(AGES, lags)] + [self.run_of("failure", "adaptive", phases, "reuse", cross=lambda t: tail, eligible=hints, repetition=repetition)]
        self.assertEqual(self.held(h26(failure(1, (21, 25, 40, 80), 0.9) + failure(2, (5, 10, 25, 81), 1.0) + failure(3, (5, 10, 25, 60), 0.85))), "held in 1/3")

    def test_h27_and_h31_compare_the_start_of_the_last_passing_stretch(self):
        def step(configuration, repetition, recovery):
            return self.run_of("step", configuration, self.STEP, repetition=repetition, passes=lambda t: t < 100 or t >= 340 or t in (110,) or t >= 100 + recovery)
        self.assertEqual(stable_recovery(step("istio", 1, 70), "uneven"), 70, "the window that passes in between does not count")
        self.assertEqual(stable_recovery(step("istio", 1, 240), "uneven"), 240, "never: the phase length")
        runs = [step(c, n, r) for n, pair in enumerate([(30, 40), (40, 40), (70, 30)], 1) for c, r in zip(("adaptive", "istio"), pair)]
        self.assertEqual(self.held(h27(runs, "bounded")), "held in 1/3")
        runs = [step(c, n, r) for n, pair in enumerate([(30, 40), (40, 40), (70, 30)], 1) for c, r in zip(("adaptive", "istio-adaptive"), pair)]
        self.assertEqual(self.held(h31(runs, "bounded")), "held in 2/3")

    def test_h28_to_h30_judge_istio(self):
        def limit(repetition, ejections, passes=False):
            return self.run_of("step", "istio-eject10", [("before", 100, True), ("uneven", 240, passes)], repetition=repetition, ejections=ejections)
        runs = [limit(1, [(0, []), (50, ["zone-a"]), (60, []), (340, ["zone-a"])]), limit(2, [(0, []), (150, ["zone-a"])]), limit(3, [(0, [])], True), limit(4, None)]
        self.assertEqual(self.held(h28(runs)), "held in 1/3", "only ejections inside the phase count, and a round without the sidecar's view not at all")
        runs = [self.run_of("zone-failure", c, [("zone-down", 200, p)], repetition=n)
                for n, pair in enumerate([(False, False), (True, False), (False, True)], 1) for c, p in zip(("istio-eject34", "istio-eject67"), pair)]
        self.assertEqual(self.held(h29(runs)), "held in 1/3")
        back = [(150, self.EXPANDED), (350, self.LOCAL)]
        runs = [self.run_of("step", "istio-adaptive", self.STEP, "reuse", back, lambda t, lag=lag: 0.5 if t < 350 + lag else 0.1, window=1, repetition=n)
                for n, lag in enumerate((15, 16), 1)]
        self.assertEqual(self.held(h30(runs, "reuse")), "held in 1/2")

    def test_h32_to_h35_judge_the_load_levels(self):
        phases = lambda name: [("before", 100, True), (name, 240, True)]
        loaded = [self.run_of("remote-loaded-65", "adaptive", phases("loaded"), repetition=n, eligible=e, late_pass=p) for n, (e, p) in enumerate([
            ([(0, "zone-a"), (110, "zone-a,zone-b"), (150, "zone-a,zone-c")], True), ([(0, "zone-a"), (200, "zone-a,zone-b")], True), ([(0, "zone-a")], False)], 1)]
        self.assertEqual(self.held(h32(loaded, "bounded")), "held in 1/3")
        after = [self.run_of("step", "adaptive", self.STEP, repetition=n, dynamics={"after": {"locality_return_s": s}}) for n, s in enumerate((150, 160, None), 1)]
        self.assertEqual(self.held(h33(after, "bounded")), "held in 1/3")
        high = [self.run_of("capacity-45", "adaptive", phases("high"), repetition=n, eligible=e) for n, e in enumerate([
            [(0, "zone-a"), (340, "*")], [(0, "zone-a"), (200, "zone-a,zone-b")], [(0, "zone-a,zone-c")]], 1)]
        self.assertEqual(self.held(h34(high, "bounded")), "held in 1/3")
        fits = [self.run_of("capacity-25", "adaptive", phases("high"), repetition=n, decisions=[(t, self.EXPANDED)], late_pass=p)
                for n, (t, p) in enumerate([(145, True), (146, True), (120, False)], 1)]
        self.assertEqual(self.held(h35(fits)), "held in 1/3")

    def test_every_hypothesis_is_reported_and_one_without_runs_has_no_data(self):
        rows = evaluate_targeted([])
        self.assertEqual(sorted({r["id"] for r in rows}), [f"H{n}" for n in range(22, 36)])
        self.assertEqual({r["verdict"] for r in rows}, {"no data"})
        # Extra connection-age modes (age-1s/20s/60s) do not create bogus H1-H21 rows.
        aged = [self.run_of("failure", "adaptive", [("before", 60, True), ("outage", 60, True), ("restored", 60, True)],
                            mode=m, dynamics={"outage": {"slo_recovery_s": 20}}) for m in ("bounded", "age-1s", "age-60s")]
        h1_modes = [r["mode"] for r in evaluate(aged, ["adaptive"]) if r["id"] == "H1"]
        self.assertEqual(h1_modes, ["bounded"])

    def test_ejections_are_the_changes_the_callers_sidecar_sees(self):
        def poll(t, flags):
            return {"local_ms": t, "sidecars": {"zone-a": {"hosts": {"10.0.0.1:80": {"zone": "zone-a", "health_flags": flags}}}}}
        records = [poll(0, "healthy"), poll(5, "healthy"), {"local_ms": 10, "sidecars": {"zone-a": {"error": "timeout"}}}, poll(15, "/failed_outlier_check")]
        self.assertEqual(ejection_series(records, 100, "zone-a"), [(100, []), (115, ["zone-a"])])


class OperatorScalingTest(unittest.TestCase):
    def test_scaling_preserves_decisions(self):
        spec = locality_config(0.25)["spec"]
        true_utilization = 0.9
        observed = true_utilization * 0.25
        self.assertAlmostEqual(spec["scoring"]["cpuUtilizationWeight"] * observed, 25 * true_utilization)
        self.assertEqual(observed >= spec["capacity"]["destinationCPUUtilizationLimit"], true_utilization >= 0.85)
        self.assertIsNone(locality_config(1.0))


if __name__ == "__main__":
    unittest.main()


class ClockTest(unittest.TestCase):
    def state(self, monotonic_s, raw_s, tick=10_000):
        return {"monotonic_ns": int(monotonic_s * 1e9), "raw_ns": int(raw_s * 1e9), "tick": tick}

    def test_rate_fault_or_odd_tick_fails_the_run(self):
        host = (self.state(0, 0), self.state(600, 600))
        sound = clock_summary({"n": self.state(0, 0)}, {"n": self.state(600, 600.1)}, *host)
        self.assertTrue(sound["ok"])
        slow = clock_summary({"n": self.state(0, 0)}, {"n": self.state(576, 600)}, *host)
        self.assertFalse(slow["ok"])
        self.assertAlmostEqual(slow["nodes"]["n"]["ratio"], 0.96)
        self.assertFalse(clock_summary({"n": self.state(0, 0, 9606)}, {"n": self.state(600, 600)}, *host)["ok"])
        self.assertTrue(clock_summary({"n": self.state(0, 0, 9999)}, {"n": self.state(600, 600, 9999)}, *host)["ok"],
                        "chrony's tick 9999 shifts the rate by 0.01 %")
        self.assertFalse(clock_summary({"n": self.state(0, 0)}, {}, *host)["ok"], "a node without a sample is not sound")

