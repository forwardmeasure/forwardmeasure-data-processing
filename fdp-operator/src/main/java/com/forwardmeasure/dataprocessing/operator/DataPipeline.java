package com.forwardmeasure.dataprocessing.operator;

import io.fabric8.kubernetes.api.model.Namespaced;
import io.fabric8.kubernetes.client.CustomResource;
import io.fabric8.kubernetes.model.annotation.Group;
import io.fabric8.kubernetes.model.annotation.Plural;
import io.fabric8.kubernetes.model.annotation.ShortNames;
import io.fabric8.kubernetes.model.annotation.Version;

/**
 * Kube-native {@code DataPipeline} Custom Resource ({@code fdp.forwardmeasure.com/v1alpha1}).
 *
 * <p>Reconciled into a Kubernetes {@code batch/v1 Job} for {@code BOUNDED} pipelines or a Flink
 * Kubernetes Operator {@code flink.apache.org/v1beta1 FlinkDeployment} for {@code CONTINUOUS}
 * pipelines.
 */
@Group("fdp.forwardmeasure.com")
@Version("v1alpha1")
@Plural("datapipelines")
@ShortNames("dp")
public class DataPipeline extends CustomResource<DataPipelineSpec, DataPipelineStatus>
    implements Namespaced {

  @Override
  protected DataPipelineStatus initStatus() {
    return new DataPipelineStatus();
  }
}
