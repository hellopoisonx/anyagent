package sandbox

import "fmt"

// buildSandbox constructs a direct agent-sandbox Sandbox CR manifest for
// tenantID, optionally configuring pre-start gVisor restore hints when restore
// is non-nil.
func (k *K8sClient) buildSandbox(tenantID string, restore *RestoreSpec) sandboxCR {
	name := SandboxName(tenantID)
	svcEnabled := true
	automount := false
	labels := map[string]string{
		"app.kubernetes.io/name":       "anyagent-worker",
		"app.kubernetes.io/managed-by": "anyagent",
		labelTenant:                    tenantID,
	}
	env := []EnvVar{
		{Name: "ANYAGENT_TENANT_ID", Value: tenantID},
		{Name: "ANYAGENT_WORKER_LISTEN", Value: fmt.Sprintf(":%d", k.cfg.WorkerPort)},
		{Name: "ANYAGENT_WORKSPACE", Value: "/workspace"},
	}
	env = append(env, k.cfg.ExtraEnv...)

	podAnnotations := map[string]string{
		labelTenant: tenantID,
	}
	workspaceVol := volume{Name: "workspace", EmptyDir: &emptyDirVolumeSource{}}
	var nodeName string
	if restore != nil {
		nodeName = restore.NodeName
		if restore.HostImagePath != "" {
			podAnnotations[annotationRestoreHostImagePath] = restore.HostImagePath
		}
		if restore.WorkspaceHostPath != "" {
			workspaceVol = volume{
				Name: "workspace",
				HostPath: &hostPathVolumeSource{
					Path: restore.WorkspaceHostPath,
					Type: "Directory",
				},
			}
		}
	}

	return sandboxCR{
		APIVersion: agentSandboxAPIVersion,
		Kind:       agentSandboxKind,
		Metadata: objectMeta{
			Name:      name,
			Namespace: k.cfg.Namespace,
			Labels:    labels,
		},
		Spec: sandboxSpec{
			OperatingMode:   "Running",
			Service:         &svcEnabled,
			FailedPodPolicy: "Recreate",
			PodTemplate: podTemplate{
				ObjectMeta: podMetadata{
					Labels: map[string]string{
						"app.kubernetes.io/name": "anyagent-worker",
						labelTenant:              tenantID,
					},
					Annotations: podAnnotations,
				},
				Spec: podSpec{
					NodeName:                     nodeName,
					RuntimeClassName:             k.cfg.RuntimeClassName,
					AutomountServiceAccountToken: &automount,
					Containers: []container{
						{
							Name:    "worker",
							Image:   k.cfg.WorkerImage,
							Command: []string{"anyagent-worker"},
							Env:     env,
							Ports: []containerPort{
								{Name: "grpc-bus", ContainerPort: k.cfg.WorkerPort, Protocol: "TCP"},
							},
							ReadinessProbe: &probe{
								HTTPGet:       &httpGetAction{Path: "/healthz", Port: k.cfg.WorkerPort},
								PeriodSeconds: 2,
							},
							VolumeMounts: []volumeMount{
								{Name: "workspace", MountPath: "/workspace"},
							},
						},
					},
					Volumes: []volume{workspaceVol},
				},
			},
		},
	}
}

func (k *K8sClient) buildSandboxClaim(tenantID string) sandboxClaim {
	name := SandboxName(tenantID)
	return sandboxClaim{
		APIVersion: agentSandboxExtensionsAPIVersion,
		Kind:       sandboxClaimKind,
		Metadata: objectMeta{
			Name:      name,
			Namespace: k.cfg.Namespace,
			Labels: map[string]string{
				"app.kubernetes.io/managed-by": "anyagent",
				labelSafeTenant:                tenantID,
			},
		},
		Spec: sandboxClaimSpec{
			WarmPoolRef: sandboxWarmPoolRef{Name: k.cfg.WarmPoolName},
			AdditionalPodMetadata: podMetadata{
				Labels: map[string]string{
					labelSafeTenant: tenantID,
				},
				Annotations: map[string]string{
					labelTenant: tenantID,
				},
			},
		},
	}
}
