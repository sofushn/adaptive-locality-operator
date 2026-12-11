# Adaptive locality operator

Code for the master's thesis: a Kubernetes operator that keeps Service traffic
in its own zone while that zone has capacity, and sends part of it to another
zone when it does not. It decides from node CPU and measured latency between
nodes, and applies the decision by writing only the zone hints on the
EndpointSlices that Kubernetes already maintains. kube-proxy is unmodified.

The folder also contains the test suite that ran the experiments on the UCloud
clusters.

## Contents

| Path | Contents |
| --- | --- |
| `cmd/main.go` | The operator |
| `cmd/latency-probe` | Measures latency between nodes, one pod per worker |
| `internal/policy` | The decision rule, without any cluster access |
| `internal/controller` | Reconciler, admission webhook, policy status and metrics |
| `internal/metricsserver`, `internal/nodelatency` | Readers of the two signals, CPU and latency |
| `internal/localityapi`, `config/crds` | The two custom resources |
| `config/` | Kubernetes manifests |
| `cmd/loadgen`, `cmd/testbackend` | Load generator and backend used by the experiments |
| `experiments/` | Test suite: harness, suites, cluster profiles and analysis |
| `experiments/HYPOTHESES.md` | The hypotheses and the condition that decides each one |

## Requirements

- Go 1.26 and Python 3.9 or newer (standard library only)
- Docker with Buildx
- kubectl and OpenSSL
- A Kubernetes cluster with Metrics Server, kube-proxy, and the labels
  `topology.kubernetes.io/zone` and `topology.kubernetes.io/region` on its
  workers. The thesis used k3s 1.37.

## Run the tests

```sh
go test ./...
python3 -m unittest discover -s experiments/tests
```

`cmd/loadgen` reads Linux kernel clocks and builds only on Linux. On another
system, run the Go tests in a container:

```sh
docker run --rm -v "$PWD":/src:ro -w /src golang:1.26 go test ./...
```

## Install the operator

Build the two images and make them available to the cluster's nodes, either
through a registry (and change the image names in `config/operator/deployment.yaml`
and `config/probe/daemonset.yaml`) or by importing them, for example with
`k3d image import`:

```sh
docker build -f Containerfile -t adaptive-locality-operator:latest .
docker build -f Containerfile.latency-probe -t adaptive-locality-latency-probe:latest .
```

The admission webhook needs a certificate. These steps create a self-signed one
and install everything into the namespace `thesis-system`:

```sh
openssl req -x509 -newkey rsa:2048 -nodes -days 365 \
  -config config/operator/webhook-tls.cnf -keyout tls.key -out tls.crt

kubectl apply -f config/namespace.yaml
kubectl -n thesis-system create secret tls adaptive-locality-operator-webhook-tls \
  --cert=tls.crt --key=tls.key
kubectl apply -k config/crds
kubectl wait --for=condition=Established --timeout=60s \
  crd/adaptivelocalityconfigs.adaptive-locality-operator.io \
  crd/adaptivelocalitypolicies.adaptive-locality-operator.io
kubectl apply -k config
kubectl patch mutatingwebhookconfiguration adaptive-locality-operator --type=json \
  -p "[{\"op\":\"replace\",\"path\":\"/webhooks/0/clientConfig/caBundle\",\"value\":\"$(openssl base64 -A -in tls.crt)\"}]"

kubectl -n thesis-system rollout status deployment/adaptive-locality-operator
kubectl -n thesis-system rollout status daemonset/adaptive-locality-latency-probe
```

## Use it

Annotate a Service to opt in:

```sh
kubectl annotate service SERVICE adaptive-locality-operator.io/topology-mode=Adaptive
```

| Value | Behaviour |
| --- | --- |
| `Adaptive` | Prefers the source region and may cross regions when needed |
| `AdaptiveRegionOnly` | The operator's plan never leaves the source region |

Do not combine it with `spec.trafficDistribution` or
`service.kubernetes.io/topology-mode: Auto`, which turn on Kubernetes' own
hint policies.

The operator creates an `AdaptiveLocalityPolicy` with the Service's name. Its
status holds the current decision for each zone and the settings in effect:

```sh
kubectl get adaptivelocalitypolicy SERVICE -o yaml
```

Settings can be changed for the cluster in an `AdaptiveLocalityConfig` named
`default`, or for one Service in its policy. The fields and their defaults are
described in `config/crds`.

## Run the experiments

The harness installs the operator and the workload, measures each zone's
capacity, runs a suite and analyses it. Everything that depends on the cluster
is in a profile. `ruc.json` and `ruc2.json` are the two UCloud clusters of the
thesis: one control plane and three workers, one per zone.

| Suite | Contents | Runs per round |
| --- | --- | --- |
| `campaign.json` | The thesis's suite, with the comparison part and the factor part | 160 |
| `check.json` | Mechanism check: does each configuration route as it should | 7 |
| `manipulation-check.json` | Manipulation check: do the settings of the factor part take effect | 3 |
| `dev.json` | Short version of the comparison part, used by a harness test | – |

The comparison part has 120 runs per round: every configuration in 12
scenarios. The factor part has 49 and varies the signal period, the connection
lifetime, Istio's ejection limit and the load levels. Nine runs are in both
parts and run once here, which gives 160.

For the thesis, the two parts were separate suite files and ran one after the
other, 12 rounds each, so those nine ran in both. This folder joins them into
one suite with the same scenarios, configurations and connection modes. The
order of the runs within a round is therefore not the one the thesis used. The
24 runs per round that the thesis mentions but does not report are left out.

### Prepare a cluster

1. Copy `experiments/profiles/ruc.json` and change the kubeconfig and kubectl
   paths (relative to `experiments/`), the image names, `node_zones`, and the
   `node_control` commands that freeze and resume a worker in the
   `zone-failure` scenario. The UCloud profiles name the exact images the
   campaigns ran, so do not build new images with them.
2. `experiments/ucloud/registry.yaml` runs an image registry on the control
   plane. `experiments/ucloud/setup-nodes.sh` points the nodes at it and loads
   the kernel module for the emulated delay. Both are only needed for a cluster
   without a registry.
3. Build, install and check, with `PROFILE` as the path to the profile:

   ```sh
   python3 experiments/testbed.py -p PROFILE label-nodes
   python3 experiments/testbed.py -p PROFILE preflight
   python3 experiments/testbed.py -p PROFILE images
   python3 experiments/testbed.py -p PROFILE install
   python3 experiments/testbed.py -p PROFILE preflight --installed
   ```

The harness creates privileged pods that add network delay to the nodes, and
some scenarios remove backends or freeze a worker. Use a cluster made for
testing.

### Run and analyse a suite

```sh
python3 experiments/testbed.py -p PROFILE calibrate
python3 experiments/testbed.py -p PROFILE run experiments/suites/campaign.json --round 1
python3 experiments/analysis/analyze.py experiments/results/NAME/campaign/round-1
python3 experiments/analysis/hypotheses.py experiments/results/NAME/campaign/round-1
```

`NAME` is the `name` in the profile. Loads are fractions of the calibrated
capacity, so calibrate before every round. A stopped run is resumed by running
the same command again. `hypotheses.py` takes several rounds at once and gives
one verdict over them, for each of H1–H35.

On a UCloud cluster, `experiments/ucloud/campaign.sh` runs on the control plane
and repeats these steps for every round, after both checks have passed. A round
takes about 26 hours.

The recorded results are not included.
