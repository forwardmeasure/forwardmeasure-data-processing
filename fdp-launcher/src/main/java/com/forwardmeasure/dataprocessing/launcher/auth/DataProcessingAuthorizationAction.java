package com.forwardmeasure.dataprocessing.launcher.auth;

import com.forwardmeasure.authzen.Action;

/** AuthZEN action vocabulary for {@code forwardmeasure-data-processing}. */
public enum DataProcessingAuthorizationAction implements Action {
  PIPELINE_RUN_LAUNCH("pipeline-run:launch"),
  PIPELINE_RUN_READ("pipeline-run:read"),
  PIPELINE_RUN_CANCEL("pipeline-run:cancel"),
  PIPELINE_VALIDATE("pipeline:validate");

  private final String scope;

  DataProcessingAuthorizationAction(String scope) {
    this.scope = scope;
  }

  @Override
  public String scope() {
    return scope;
  }
}
