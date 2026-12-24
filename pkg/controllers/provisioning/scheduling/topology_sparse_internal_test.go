/*
Copyright The Kubernetes Authors.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

package scheduling

import (
	"context"
	"maps"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/uuid"
	"k8s.io/utils/clock"
	fakecr "sigs.k8s.io/controller-runtime/pkg/client/fake"

	v1 "sigs.k8s.io/karpenter/pkg/apis/v1"
	"sigs.k8s.io/karpenter/pkg/cloudprovider"
	"sigs.k8s.io/karpenter/pkg/cloudprovider/fake"
	"sigs.k8s.io/karpenter/pkg/controllers/state"
	"sigs.k8s.io/karpenter/pkg/scheduling"
	"sigs.k8s.io/karpenter/pkg/test"
)

var _ = Describe("Sparse Hostname Topology", func() {
	makeStateNode := func(name string, labels map[string]string, taints ...corev1.Taint) *state.StateNode {
		sn := state.NewNode()
		l := map[string]string{corev1.LabelHostname: name}
		maps.Copy(l, labels)
		sn.Node = test.Node(test.NodeOptions{
			ObjectMeta: metav1.ObjectMeta{Name: name, Labels: l},
			Taints:     taints,
		})
		return sn
	}

	It("should keep sparse domains empty for unoccupied hostnames and honor Register/Unregister for anti-affinity", func() {
		cp := fake.NewCloudProvider()
		kubeClient := fakecr.NewFakeClient()
		cl := state.NewCluster(&clock.RealClock{}, kubeClient, cp)
		np := test.NodePool()
		its := map[string][]*cloudprovider.InstanceType{np.Name: fake.InstanceTypes(5)}
		stateNodes := []*state.StateNode{
			makeStateNode("node-a", nil),
			makeStateNode("node-b", nil),
		}
		pod := test.Pod(test.PodOptions{
			ObjectMeta: metav1.ObjectMeta{Labels: map[string]string{"app": "web"}, UID: uuid.NewUUID()},
			PodAntiRequirements: []corev1.PodAffinityTerm{{
				LabelSelector: &metav1.LabelSelector{MatchLabels: map[string]string{"app": "web"}},
				TopologyKey:   corev1.LabelHostname,
			}},
		})

		topo, err := NewTopology(context.Background(), kubeClient, cl, stateNodes, []*v1.NodePool{np}, its, []*corev1.Pod{pod})
		Expect(err).ToNot(HaveOccurred())
		Expect(topo.topologyGroups).To(HaveLen(1))
		for _, tg := range topo.topologyGroups {
			Expect(tg.knownHostnames).ToNot(BeNil())
			Expect(tg.emptyDomains).To(BeNil())
			Expect(tg.domains).To(BeEmpty())

			// Multi-hostname query sees both unoccupied hostnames.
			req, _ := tg.Get(pod,
				scheduling.NewRequirement(corev1.LabelHostname, corev1.NodeSelectorOpExists),
				scheduling.NewRequirement(corev1.LabelHostname, corev1.NodeSelectorOpExists),
			)
			Expect(req.Values()).To(ConsistOf("node-a", "node-b"))

			// Recording on node-a removes it from anti-affinity options while keeping node-b.
			tg.Record("node-a")
			Expect(tg.domains).To(Equal(map[string]int32{"node-a": 1}))
			req, _ = tg.Get(pod,
				scheduling.NewRequirement(corev1.LabelHostname, corev1.NodeSelectorOpExists),
				scheduling.NewRequirement(corev1.LabelHostname, corev1.NodeSelectorOpExists),
			)
			Expect(req.Values()).To(ConsistOf("node-b"))

			// Registering a new hostname makes it visible in O(1).
			topo.Register(corev1.LabelHostname, "node-c")
			req, _ = tg.Get(pod,
				scheduling.NewRequirement(corev1.LabelHostname, corev1.NodeSelectorOpExists),
				scheduling.NewRequirement(corev1.LabelHostname, corev1.NodeSelectorOpIn, "node-a", "node-c"),
			)
			Expect(req.Values()).To(ConsistOf("node-c"))

			// Unregistering an occupied hostname clears both knownHostnames and domains.
			topo.Unregister(corev1.LabelHostname, "node-a")
			Expect(tg.domains).ToNot(HaveKey("node-a"))
			req, _ = tg.Get(pod,
				scheduling.NewRequirement(corev1.LabelHostname, corev1.NodeSelectorOpExists),
				scheduling.NewRequirement(corev1.LabelHostname, corev1.NodeSelectorOpExists),
			)
			Expect(req.Values()).To(ConsistOf("node-b", "node-c"))
		}
	})

	It("should preserve nodeFilter semantics on multi-hostname spread queries before and after Register", func() {
		cp := fake.NewCloudProvider()
		kubeClient := fakecr.NewFakeClient()
		cl := state.NewCluster(&clock.RealClock{}, kubeClient, cp)
		np := test.NodePool()
		its := map[string][]*cloudprovider.InstanceType{np.Name: fake.InstanceTypes(5)}
		stateNodes := []*state.StateNode{
			makeStateNode("gpu-node", map[string]string{"pool": "gpu"}),
			makeStateNode("std-node", map[string]string{"pool": "std"}),
			makeStateNode("tainted-gpu-node", map[string]string{"pool": "gpu"}, corev1.Taint{Key: "dedicated", Value: "other", Effect: corev1.TaintEffectNoSchedule}),
		}
		pod := test.Pod(test.PodOptions{
			ObjectMeta:   metav1.ObjectMeta{Labels: map[string]string{"app": "gpu-app"}, UID: uuid.NewUUID()},
			NodeSelector: map[string]string{"pool": "gpu"},
			TopologySpreadConstraints: []corev1.TopologySpreadConstraint{{
				MaxSkew:            1,
				TopologyKey:        corev1.LabelHostname,
				WhenUnsatisfiable:  corev1.DoNotSchedule,
				NodeAffinityPolicy: new(corev1.NodeInclusionPolicyHonor),
				NodeTaintsPolicy:   new(corev1.NodeInclusionPolicyHonor),
				LabelSelector:      &metav1.LabelSelector{MatchLabels: map[string]string{"app": "gpu-app"}},
			}},
		})

		topo, err := NewTopology(context.Background(), kubeClient, cl, stateNodes, []*v1.NodePool{np}, its, []*corev1.Pod{pod})
		Expect(err).ToNot(HaveOccurred())
		Expect(topo.topologyGroups).To(HaveLen(1))
		for _, tg := range topo.topologyGroups {
			Expect(tg.knownHostnames).ToNot(BeNil())
			Expect(tg.sparseHostnameAllowed).ToNot(BeNil())

			// Before Register: multi-hostname Exists query excludes std-node (does not match pool=gpu).
			_, valid := tg.Get(pod,
				scheduling.NewRequirement(corev1.LabelHostname, corev1.NodeSelectorOpExists),
				scheduling.NewRequirement(corev1.LabelHostname, corev1.NodeSelectorOpExists),
			)
			Expect(valid.UnsortedList()).To(ConsistOf("gpu-node"))

			// Multi-hostname In query also excludes std-node before Register.
			_, valid = tg.Get(pod,
				scheduling.NewRequirement(corev1.LabelHostname, corev1.NodeSelectorOpExists),
				scheduling.NewRequirement(corev1.LabelHostname, corev1.NodeSelectorOpIn, "gpu-node", "std-node"),
			)
			Expect(valid.UnsortedList()).To(ConsistOf("gpu-node"))

			// After Register: std-node becomes registered (matching dense Register semantics).
			topo.Register(corev1.LabelHostname, "std-node")
			_, valid = tg.Get(pod,
				scheduling.NewRequirement(corev1.LabelHostname, corev1.NodeSelectorOpExists),
				scheduling.NewRequirement(corev1.LabelHostname, corev1.NodeSelectorOpExists),
			)
			Expect(valid.UnsortedList()).To(ConsistOf("gpu-node", "std-node"))
		}
	})

	It("should fall back to dense domains when a NodePool explicitly declares hostname requirements", func() {
		cp := fake.NewCloudProvider()
		kubeClient := fakecr.NewFakeClient()
		cl := state.NewCluster(&clock.RealClock{}, kubeClient, cp)
		np := test.NodePool(v1.NodePool{
			Spec: v1.NodePoolSpec{
				Template: v1.NodeClaimTemplate{
					Spec: v1.NodeClaimTemplateSpec{
						Requirements: []v1.NodeSelectorRequirementWithMinValues{{
							Key:      corev1.LabelHostname,
							Operator: corev1.NodeSelectorOpIn,
							Values:   []string{"fixed-host"},
						}},
					},
				},
			},
		})
		its := map[string][]*cloudprovider.InstanceType{np.Name: fake.InstanceTypes(5)}
		pod := test.Pod(test.PodOptions{
			ObjectMeta: metav1.ObjectMeta{Labels: map[string]string{"app": "web"}, UID: uuid.NewUUID()},
			PodAntiRequirements: []corev1.PodAffinityTerm{{
				LabelSelector: &metav1.LabelSelector{MatchLabels: map[string]string{"app": "web"}},
				TopologyKey:   corev1.LabelHostname,
			}},
		})

		topo, err := NewTopology(context.Background(), kubeClient, cl, nil, []*v1.NodePool{np}, its, []*corev1.Pod{pod})
		Expect(err).ToNot(HaveOccurred())
		Expect(topo.topologyGroups).To(HaveLen(1))
		for _, tg := range topo.topologyGroups {
			Expect(tg.knownHostnames).To(BeNil())
			Expect(tg.domains).To(HaveKey("fixed-host"))
		}
	})
})
