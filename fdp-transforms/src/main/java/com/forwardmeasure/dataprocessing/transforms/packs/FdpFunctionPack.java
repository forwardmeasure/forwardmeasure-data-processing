package com.forwardmeasure.dataprocessing.transforms.packs;

import org.apache.beam.sdk.extensions.sql.meta.provider.UdfUdafProvider;

/**
 * A function pack: named Beam SQL functions under a name and version, such as {@code fdp.core@1}.
 *
 * <p>A pack is Beam's own {@link UdfUdafProvider} with a name. FDP finds packs on the class path
 * with {@link java.util.ServiceLoader} ({@code META-INF/services/} this interface) and registers a
 * pack's functions only with the SQL steps that name it in {@code functions:}.
 *
 * <p>Rules every function keeps (design 3.3):
 *
 * <ul>
 *   <li>It returns only types Beam SQL maps: scalars, lists, maps, and lists of maps.
 *   <li>It never loses a value: what it cannot convert, it returns under {@code unresolved}.
 *   <li>It throws only on an unexpected failure, which lands in the step's error output.
 * </ul>
 */
public interface FdpFunctionPack extends UdfUdafProvider {

  /** The pack's name, such as {@code fdp.core}. */
  String name();

  /** The pack's version; a change in any function's behaviour is a new version. */
  int version();

  /** {@code name@version}, as steps reference the pack. */
  default String reference() {
    return name() + "@" + version();
  }
}
