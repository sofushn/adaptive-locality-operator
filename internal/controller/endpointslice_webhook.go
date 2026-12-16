package controller

import (
	"context"
	"fmt"

	api "github.com/sofushn/adaptive-locality-operator/internal/localityapi"
	"github.com/sofushn/adaptive-locality-operator/internal/policy"
	corev1 "k8s.io/api/core/v1"
	discoveryv1 "k8s.io/api/discovery/v1"
	"k8s.io/apimachinery/pkg/api/equality"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/log"
	"sigs.k8s.io/controller-runtime/pkg/webhook/admission"
)

const (
	endpointSliceWebhookPath = "/mutate-endpointslice-hints"
	operatorUsername         = "system:serviceaccount:thesis-system:adaptive-locality-operator"
)

type endpointSliceHintDefaulter struct {
	reader        client.Reader
	nodeCPUReader NodeCPUReader
	routingStates *RoutingStateStore
	usePolicies   bool
}

// Default fails open. failurePolicy only covers an unreachable webhook; an
// error returned here would deny the native controller's membership write.
func (d *endpointSliceHintDefaulter) Default(ctx context.Context, endpointSlice *discoveryv1.EndpointSlice) error {
	original := endpointSlice.DeepCopy()
	if err := d.defaultHints(ctx, endpointSlice); err != nil {
		*endpointSlice = *original
		admissionFailures.WithLabelValues(endpointSlice.Namespace, endpointSlice.Labels[discoveryv1.LabelServiceName]).Inc()
		log.FromContext(ctx).Error(err, "admitted EndpointSlice without operator hints",
			"endpointSlice", client.ObjectKeyFromObject(endpointSlice))
	}
	return nil
}

func (d *endpointSliceHintDefaulter) defaultHints(ctx context.Context, endpointSlice *discoveryv1.EndpointSlice) error {
	enabled, err := adaptiveHintsEnabledForSlice(ctx, d.reader, endpointSlice)
	if err != nil || !enabled {
		if err == nil {
			log.FromContext(ctx).V(1).Info("skipping EndpointSlice admission without adaptive routing opt-in",
				"endpointSlice", client.ObjectKeyFromObject(endpointSlice))
		}
		return err
	}

	regionOnly, err := regionOnlyForSlice(ctx, d.reader, endpointSlice)
	if err != nil {
		return err
	}
	request, requestErr := admission.RequestFromContext(ctx)
	if requestErr == nil && request.UserInfo.Username == operatorUsername {
		if regionOnly {
			nodes, endpoints, err := adaptiveInputs(ctx, d.reader, nil, []*discoveryv1.EndpointSlice{endpointSlice})
			if err != nil {
				return err
			}
			hints := make([][]string, len(endpoints))
			for i, endpoint := range endpointSlice.Endpoints {
				if endpoint.Hints != nil {
					for _, zone := range endpoint.Hints.ForZones {
						hints[i] = append(hints[i], zone.Name)
					}
				}
			}
			_, err = setHintZones(endpointSlice, policy.LimitHintsToRegions(endpoints, hints, policy.RegionsByZone(nodes)))
			return err
		}
		log.FromContext(ctx).Info("preserved operator EndpointSlice hint plan",
			"endpointSlice", client.ObjectKeyFromObject(endpointSlice),
			"username", request.UserInfo.Username,
		)
		return nil
	}

	endpointSlices, err := endpointSlicesForService(ctx, d.reader, endpointSlice)
	if err != nil {
		return err
	}
	var plan adaptivePlan
	service := client.ObjectKey{Namespace: endpointSlice.Namespace, Name: endpointSlice.Labels[discoveryv1.LabelServiceName]}
	state := map[string]policy.ZoneRoutingState(nil)
	planSource := "cpu-fallback"
	if d.routingStates != nil {
		state = d.routingStates.Get(service)
	}
	if d.usePolicies {
		state = nil
		p := &api.AdaptiveLocalityPolicy{}
		if err := d.reader.Get(ctx, service, p); err != nil {
			if !apierrors.IsNotFound(err) {
				return err
			}
		} else {
			svc := &corev1.Service{}
			if err := d.reader.Get(ctx, service, svc); err != nil {
				return err
			}
			owner := metav1.GetControllerOf(p)
			if p.Spec.ServiceRef.Name == service.Name && owner != nil && owner.Kind == "Service" && owner.APIVersion == "v1" && owner.UID == svc.UID {
				state = retainedPolicyState(p)
			}
		}
	}
	if len(state) > 0 {
		planSource = "retained-latency-state"
		nodes, endpoints, err := adaptiveInputs(ctx, d.reader, nil, endpointSlices)
		if err != nil {
			return err
		}
		plan = splitHintPlan(endpointSlices, policy.HintZonesForState(endpoints, state, policy.RegionsByZone(nodes), regionOnly), nil, nil, state)
	} else {
		plan, err = adaptiveHintPlan(ctx, d.reader, d.nodeCPUReader, endpointSlices, regionOnly)
		if err != nil {
			return err
		}
	}
	var hintZones [][]string
	for _, slicePlan := range plan.Slices {
		if slicePlan.EndpointSlice == endpointSlice {
			hintZones = slicePlan.HintZones
			break
		}
	}
	changedEndpoints, err := setHintZones(endpointSlice, hintZones)
	if err != nil {
		return err
	}
	if changedEndpoints > 0 {
		admissionMutations.WithLabelValues(service.Namespace, service.Name, planSource).Inc()
	}
	username := "unknown"
	if requestErr == nil {
		username = request.UserInfo.Username
	}
	log.FromContext(ctx).Info("enforced operator hints on EndpointSlice admission",
		"endpointSlice", client.ObjectKeyFromObject(endpointSlice),
		"username", username,
		"planSource", planSource,
		"changedEndpoints", changedEndpoints,
	)
	return nil
}

// SetupEndpointSliceWebhook registers hint-only admission for EndpointSlices.
func SetupEndpointSliceWebhook(manager ctrl.Manager, nodeCPUReader NodeCPUReader, routingStates *RoutingStateStore) error {
	return ctrl.NewWebhookManagedBy(manager, &discoveryv1.EndpointSlice{}).
		WithDefaulter(&endpointSliceHintDefaulter{reader: manager.GetAPIReader(), nodeCPUReader: nodeCPUReader, routingStates: routingStates, usePolicies: true}).
		WithDefaulterCustomPath(endpointSliceWebhookPath).
		Complete()
}

func setHintZones(endpointSlice *discoveryv1.EndpointSlice, hintZones [][]string) (int, error) {
	if len(hintZones) != len(endpointSlice.Endpoints) {
		return 0, fmt.Errorf("hint plan has %d endpoints, EndpointSlice has %d", len(hintZones), len(endpointSlice.Endpoints))
	}
	changed := 0
	for i := range endpointSlice.Endpoints {
		endpoint := &endpointSlice.Endpoints[i]
		var desired *discoveryv1.EndpointHints
		if len(hintZones[i]) > 0 {
			desired = &discoveryv1.EndpointHints{ForZones: make([]discoveryv1.ForZone, len(hintZones[i]))}
			for zoneIndex, zone := range hintZones[i] {
				desired.ForZones[zoneIndex].Name = zone
			}
		}
		if equality.Semantic.DeepEqual(endpoint.Hints, desired) {
			continue
		}
		endpoint.Hints = desired
		changed++
	}
	return changed, nil
}
