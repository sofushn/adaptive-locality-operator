package main

import (
	"flag"
	"net/http"
	"os"
	"time"

	"github.com/sofushn/adaptive-locality-operator/internal/controller"
	"github.com/sofushn/adaptive-locality-operator/internal/localityapi"
	"github.com/sofushn/adaptive-locality-operator/internal/metricsserver"
	"k8s.io/apimachinery/pkg/runtime"
	utilruntime "k8s.io/apimachinery/pkg/util/runtime"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	metricsclient "k8s.io/metrics/pkg/client/clientset/versioned"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/log/zap"
	ctrlmetrics "sigs.k8s.io/controller-runtime/pkg/metrics/server"
)

func main() {
	logOptions := zap.Options{Development: true}
	logOptions.BindFlags(flag.CommandLine)
	flag.Parse()
	ctrl.SetLogger(zap.New(zap.UseFlagOptions(&logOptions)))
	setupLog := ctrl.Log.WithName("setup")
	setupLog.Info("starting adaptive locality operator", "latencyProbeTimeout", 2*time.Second)

	scheme := runtime.NewScheme()
	utilruntime.Must(clientgoscheme.AddToScheme(scheme))
	utilruntime.Must(localityapi.AddToScheme(scheme))

	config := ctrl.GetConfigOrDie()
	manager, err := ctrl.NewManager(config, ctrl.Options{
		Scheme: scheme,
		// Plain HTTP for the experiment's in-cluster Prometheus.
		Metrics: ctrlmetrics.Options{BindAddress: ":8080"},
	})
	if err != nil {
		ctrl.Log.Error(err, "create manager")
		os.Exit(1)
	}

	metricsClient, err := metricsclient.NewForConfig(config)
	if err != nil {
		ctrl.Log.Error(err, "create Metrics Server client")
		os.Exit(1)
	}

	nodeCPUReader := controller.NewGraceCPUReader(metricsserver.NewReader(metricsClient))
	reconciler := &controller.EndpointSliceReconciler{
		UsePolicies:   true,
		Client:        manager.GetClient(),
		NodeReader:    manager.GetAPIReader(),
		NodeCPUReader: nodeCPUReader,
		LatencyReader: controller.NewProbeLatencyReader(manager.GetAPIReader(), &http.Client{Timeout: 2 * time.Second}, "thesis-system"),
		LatencyGrace:  controller.NewLatencyGrace(),
	}
	if err := reconciler.SetupWithManager(manager); err != nil {
		ctrl.Log.Error(err, "set up EndpointSlice controller")
		os.Exit(1)
	}
	if err := controller.SetupEndpointSliceWebhook(manager, nodeCPUReader, nil); err != nil {
		ctrl.Log.Error(err, "set up EndpointSlice hint webhook")
		os.Exit(1)
	}
	setupLog.Info("controller and admission webhook configured")

	if err := manager.Start(ctrl.SetupSignalHandler()); err != nil {
		ctrl.Log.Error(err, "run manager")
		os.Exit(1)
	}
}
