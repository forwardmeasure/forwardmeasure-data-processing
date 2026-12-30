package com.forwardmeasure.dataprocessing.api;

import java.util.Set;

/**
 * The members FDP's reader adds to every row it reads: where the row came from. A step that keeps a
 * provider's own cells leaves them out.
 */
public final class RecordOrigin {

  /** The file (or object) the row was read from. */
  public static final String SOURCE = "_source";

  /** The row's position in its source. */
  public static final String OFFSET = "_offset";

  /** Both. */
  public static final Set<String> MEMBERS = Set.of(SOURCE, OFFSET);

  private RecordOrigin() {}
}
