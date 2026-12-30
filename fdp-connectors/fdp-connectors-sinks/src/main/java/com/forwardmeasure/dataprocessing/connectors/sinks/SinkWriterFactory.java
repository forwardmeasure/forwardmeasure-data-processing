package com.forwardmeasure.dataprocessing.connectors.sinks;

import com.forwardmeasure.dataprocessing.api.SecretResolver;
import java.io.Serializable;

/**
 * Serializable recipe for a {@link SinkWriter}, made at compile time by a {@link SinkKind}. It
 * holds only configuration and {@code secret://} references; {@link #open} runs inside the worker's
 * {@code @Setup}, which is the only place a secret is resolved. No credential enters the job graph.
 */
public interface SinkWriterFactory extends Serializable {

  /** Opens a writer on the worker, resolving any secret through {@code secrets}. */
  SinkWriter open(SecretResolver secrets);
}
