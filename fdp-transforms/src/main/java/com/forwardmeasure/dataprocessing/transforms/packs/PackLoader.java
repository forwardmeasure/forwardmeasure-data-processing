package com.forwardmeasure.dataprocessing.transforms.packs;

import java.util.LinkedHashMap;
import java.util.Map;
import java.util.ServiceLoader;
import org.apache.beam.sdk.extensions.sql.meta.provider.UdfUdafProvider;
import org.apache.beam.sdk.extensions.yaml.frontend.sql.FunctionPacks;

/** Finds the function packs on a class path. */
public final class PackLoader {

  private PackLoader() {}

  /**
   * Every {@link FdpFunctionPack} {@code loader} can see; two packs with one reference are refused.
   */
  public static FunctionPacks load(ClassLoader loader) {
    Map<String, UdfUdafProvider> packs = new LinkedHashMap<>();
    for (FdpFunctionPack pack : ServiceLoader.load(FdpFunctionPack.class, loader)) {
      UdfUdafProvider previous = packs.put(pack.reference(), pack);
      if (previous != null) {
        throw new IllegalStateException(
            "Two function packs are both "
                + pack.reference()
                + ": "
                + previous.getClass().getName()
                + " and "
                + pack.getClass().getName());
      }
    }
    return FunctionPacks.of(packs);
  }

  /** The packs on this class's own class path. */
  public static FunctionPacks load() {
    return load(PackLoader.class.getClassLoader());
  }
}
