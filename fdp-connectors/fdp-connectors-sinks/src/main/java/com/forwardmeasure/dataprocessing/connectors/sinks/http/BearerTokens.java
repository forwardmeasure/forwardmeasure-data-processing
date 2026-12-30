package com.forwardmeasure.dataprocessing.connectors.sinks.http;

/** Where a sink's bearer token for one request comes from. */
@FunctionalInterface
public interface BearerTokens {
  /** The token to send; resolved again each time, so a rotated token is picked up. */
  String token();
}
