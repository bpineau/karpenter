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

package scenarios

import (
	"fmt"
	"time"

	appsv1 "k8s.io/api/apps/v1"

	v1 "sigs.k8s.io/karpenter/pkg/apis/v1"
	"sigs.k8s.io/karpenter/pkg/test"
	"sigs.k8s.io/karpenter/test/suites/performancev2/perf"
)

// Question: How fast do many distinct apps with hostname anti-affinity and hostname spread schedule onto a populated cluster?
//
// Real multi-tenant clusters run dozens or hundreds of distinct workloads, each creating its own hostname topology
// group, across hundreds of existing nodes. Topology construction and domain registration scale with existing nodes x
// topology groups.
var TopologyWide = perf.Scenario{
	Name:     "topologyWide",
	Group:    "topology",
	Question: "How fast do many distinct apps with hostname anti-affinity and hostname spread schedule onto a populated cluster?",
	Summary:  "N pods across large filler pods (populating ~0.4*N existing nodes) and ~0.4*N distinct apps with hostname anti-affinity or hostname spread: exercises NewTopology(existing nodes x groups) when provisioning onto an already-populated cluster.",
	Vectors:  map[perf.Vector]int{perf.VectorPods: 1000},
	Phases: []perf.PhaseSpec{
		{Name: "scaleOut", Summary: "Initial cluster population: large pods plus the first wave of distinct anti-affinity and hostname-spread apps."},
		{Name: "scaleUpExisting", Summary: "Add a second wave of distinct anti-affinity and hostname-spread apps onto the populated cluster: NewTopology over existing nodes x topology groups during provisioning."},
	},
	Run: func(r *perf.Run) {
		n := r.Size(perf.VectorPods)
		largeCount := max(10, n*4/10) // ~0.4*n existing nodes (1 pod per 16-vCPU node)
		apps := max(20, n/5)          // apps per wave (wave1: 1 replica, wave2: 2 replicas; total = n pods)
		large := r.Deployment("large", largeCount, "12", "24Gi", ownPool(r))

		wave1 := make([]*appsv1.Deployment, apps)
		wave2 := make([]*appsv1.Deployment, apps)
		for i := range apps {
			constraint := test.WithPodAntiAffinityHostname()
			if i%2 == 1 {
				constraint = test.WithHostnameSpread()
			}
			wave1[i] = r.Deployment(fmt.Sprintf("w1-%03d", i), 1, "900m", "3100Mi", ownPool(r), constraint)
			wave2[i] = r.Deployment(fmt.Sprintf("w2-%03d", i), 2, "5000m", "10Gi", ownPool(r), constraint)
		}

		// Disable consolidation so scaleUpExisting measures provisioning without concurrent disruption noise.
		r.NodePool.Spec.Disruption.ConsolidateAfter = v1.MustParseNillableDuration("Never")
		r.Create(r.NodeClass, r.NodePool)
		r.AwaitNodePoolsReady(5 * time.Minute)

		scaleOut := r.StartPhase("scaleOut")
		r.Create(large)
		r.CreateParallel(objects(wave1))
		scaleOut.AwaitScaleOut(r.Replicas(), 20*time.Minute)

		scaleUpExisting := r.StartPhase("scaleUpExisting")
		r.CreateParallel(objects(wave2))
		scaleUpExisting.AwaitScaleOut(r.Replicas(), 20*time.Minute)
	},
}
