// Package localityapi contains the experimental Kubernetes configuration API.
package localityapi

import (
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
)

var GroupVersion = schema.GroupVersion{Group: "adaptive-locality-operator.io", Version: "v1alpha1"}

type Settings struct {
	Capacity     Capacity     `json:"capacity,omitempty"`
	Scoring      Scoring      `json:"scoring,omitempty"`
	Observations Observations `json:"observations,omitempty"`
	Switching    Switching    `json:"switching,omitempty"`
}
type Capacity struct {
	DestinationCPUUtilizationLimit *float64 `json:"destinationCPUUtilizationLimit,omitempty"`
	DestinationCPURecoveryLimit    *float64 `json:"destinationCPURecoveryLimit,omitempty"`
	LocalExpansionLimit            *float64 `json:"localExpansionLimit,omitempty"`
	SpreadOnLocalLoss              *bool    `json:"spreadOnLocalLoss,omitempty"`
}
type Scoring struct {
	RTTWeight     *float64 `json:"rttWeight,omitempty"`
	CPUWeight     *float64 `json:"cpuUtilizationWeight,omitempty"`
	RemotePenalty *float64 `json:"remoteZonePenaltyMillis,omitempty"`
}
type Observations struct {
	MaxAge *metav1.Duration `json:"maxAge,omitempty"`
}
type Switching struct {
	MinimumImprovement       *float64         `json:"minimumImprovementMillis,omitempty"`
	Cooldown                 *metav1.Duration `json:"cooldown,omitempty"`
	LocalReturnStabilization *metav1.Duration `json:"localReturnStabilization,omitempty"`
	AccountMovedLoad         *bool            `json:"accountMovedLoad,omitempty"`
}
type ServiceReference struct {
	Name string `json:"name"`
}
type PolicySpec struct {
	ServiceRef ServiceReference `json:"serviceRef"`
	Settings   `json:",inline"`
}
type PolicyStatus struct {
	EffectiveSettings  *Settings          `json:"effectiveSettings,omitempty"`
	ObservedGeneration int64              `json:"observedGeneration,omitempty"`
	LastEvaluationTime metav1.Time        `json:"lastEvaluationTime,omitempty"`
	SourceZones        []SourceZone       `json:"sourceZones,omitempty"`
	Conditions         []metav1.Condition `json:"conditions,omitempty"`
}
type SourceZone struct {
	Name                    string       `json:"name"`
	State                   string       `json:"state"`
	DestinationZone         string       `json:"destinationZone,omitempty"`
	FallbackRegion          string       `json:"fallbackRegion,omitempty"`
	Reason                  string       `json:"reason"`
	LastTransitionTime      metav1.Time  `json:"lastTransitionTime"`
	Candidates              []Candidate  `json:"candidates,omitempty"`
	CapacityBlocked         bool         `json:"capacityBlocked,omitempty"`
	LocalReturnSince        *metav1.Time `json:"localReturnSince,omitempty"`
	ReceivedOverflowAt      *metav1.Time `json:"receivedOverflowAt,omitempty"`
	ExpansionCPU            *float64     `json:"expansionCPUUtilization,omitempty"`
	ExpansionDestinationCPU *float64     `json:"expansionDestinationCPUUtilization,omitempty"`
	RemoteShare             *float64     `json:"measuredRemoteShare,omitempty"`
}
type Candidate struct {
	CapacityEligible  bool    `json:"capacityEligible"`
	DestinationZone   string  `json:"destinationZone"`
	MeanEWMARTTMillis float64 `json:"meanEWMARTTMillis"`
	CPUUtilization    float64 `json:"cpuUtilization"`
	Score             float64 `json:"score"`
}
type AdaptiveLocalityPolicy struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitempty"`
	Spec              PolicySpec   `json:"spec"`
	Status            PolicyStatus `json:"status,omitempty"`
}
type AdaptiveLocalityPolicyList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitempty"`
	Items           []AdaptiveLocalityPolicy `json:"items"`
}
type AdaptiveLocalityConfig struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitempty"`
	Spec              Settings `json:"spec"`
}
type AdaptiveLocalityConfigList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitempty"`
	Items           []AdaptiveLocalityConfig `json:"items"`
}

func AddToScheme(s *runtime.Scheme) error {
	s.AddKnownTypes(GroupVersion, &AdaptiveLocalityPolicy{}, &AdaptiveLocalityPolicyList{}, &AdaptiveLocalityConfig{}, &AdaptiveLocalityConfigList{})
	metav1.AddToGroupVersion(s, GroupVersion)
	return nil
}

func copyPointer[T any](p *T) *T {
	if p == nil {
		return nil
	}
	v := *p
	return &v
}
func (in Settings) deepCopy() Settings {
	in.Capacity.DestinationCPUUtilizationLimit = copyPointer(in.Capacity.DestinationCPUUtilizationLimit)
	in.Capacity.DestinationCPURecoveryLimit = copyPointer(in.Capacity.DestinationCPURecoveryLimit)
	in.Capacity.LocalExpansionLimit = copyPointer(in.Capacity.LocalExpansionLimit)
	in.Capacity.SpreadOnLocalLoss = copyPointer(in.Capacity.SpreadOnLocalLoss)
	in.Scoring.RTTWeight = copyPointer(in.Scoring.RTTWeight)
	in.Scoring.CPUWeight = copyPointer(in.Scoring.CPUWeight)
	in.Scoring.RemotePenalty = copyPointer(in.Scoring.RemotePenalty)
	in.Observations.MaxAge = copyPointer(in.Observations.MaxAge)
	in.Switching.MinimumImprovement = copyPointer(in.Switching.MinimumImprovement)
	in.Switching.Cooldown = copyPointer(in.Switching.Cooldown)
	in.Switching.LocalReturnStabilization = copyPointer(in.Switching.LocalReturnStabilization)
	in.Switching.AccountMovedLoad = copyPointer(in.Switching.AccountMovedLoad)
	return in
}
func (in *AdaptiveLocalityPolicy) DeepCopyObject() runtime.Object {
	if in == nil {
		return (*AdaptiveLocalityPolicy)(nil)
	}
	out := *in
	out.ObjectMeta = *in.ObjectMeta.DeepCopy()
	out.Spec.Settings = in.Spec.Settings.deepCopy()
	if in.Status.EffectiveSettings != nil {
		settings := in.Status.EffectiveSettings.deepCopy()
		out.Status.EffectiveSettings = &settings
	}
	out.Status.Conditions = append([]metav1.Condition(nil), in.Status.Conditions...)
	out.Status.SourceZones = append([]SourceZone(nil), in.Status.SourceZones...)
	for i := range out.Status.SourceZones {
		out.Status.SourceZones[i].LocalReturnSince = copyPointer(in.Status.SourceZones[i].LocalReturnSince)
		out.Status.SourceZones[i].ReceivedOverflowAt = copyPointer(in.Status.SourceZones[i].ReceivedOverflowAt)
		out.Status.SourceZones[i].ExpansionCPU = copyPointer(in.Status.SourceZones[i].ExpansionCPU)
		out.Status.SourceZones[i].ExpansionDestinationCPU = copyPointer(in.Status.SourceZones[i].ExpansionDestinationCPU)
		out.Status.SourceZones[i].RemoteShare = copyPointer(in.Status.SourceZones[i].RemoteShare)
		out.Status.SourceZones[i].Candidates = append([]Candidate(nil), in.Status.SourceZones[i].Candidates...)
	}
	return &out
}
func (in *AdaptiveLocalityPolicyList) DeepCopyObject() runtime.Object {
	if in == nil {
		return (*AdaptiveLocalityPolicyList)(nil)
	}
	out := *in
	out.ListMeta = *in.ListMeta.DeepCopy()
	out.Items = make([]AdaptiveLocalityPolicy, len(in.Items))
	for i := range in.Items {
		out.Items[i] = *in.Items[i].DeepCopyObject().(*AdaptiveLocalityPolicy)
	}
	return &out
}
func (in *AdaptiveLocalityConfig) DeepCopyObject() runtime.Object {
	if in == nil {
		return (*AdaptiveLocalityConfig)(nil)
	}
	out := *in
	out.ObjectMeta = *in.ObjectMeta.DeepCopy()
	out.Spec = in.Spec.deepCopy()
	return &out
}
func (in *AdaptiveLocalityConfigList) DeepCopyObject() runtime.Object {
	if in == nil {
		return (*AdaptiveLocalityConfigList)(nil)
	}
	out := *in
	out.ListMeta = *in.ListMeta.DeepCopy()
	out.Items = make([]AdaptiveLocalityConfig, len(in.Items))
	for i := range in.Items {
		out.Items[i] = *in.Items[i].DeepCopyObject().(*AdaptiveLocalityConfig)
	}
	return &out
}
