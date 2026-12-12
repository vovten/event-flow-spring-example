"""Capability probes for the backpressure scenarios.

Reads the application fat-jar and checks the nested ``event-flow-core`` /
``event-flow-spring`` jars for the features the ``BP-*`` and ``BP-KAF-*``
scenarios require:

* ``transportWiring`` — ``DispatcherConfiguration`` passes
  ``DispatchOrigin.TRANSPORT`` to the dispatcher;
* ``overloadPolicy`` — ``DispatcherOverloadPolicy`` exists (BLOCK/REJECT).
"""

import io
import zipfile


def embedded_library(jar_path, prefix):
    """Return the nested library jar bytes from the Spring Boot fat-jar."""
    with zipfile.ZipFile(jar_path) as fat_jar:
        names = [name for name in fat_jar.namelist()
                 if name.startswith(f"BOOT-INF/lib/{prefix}") and name.endswith(".jar")]
        if not names:
            return None
        return io.BytesIO(fat_jar.read(names[0]))


def library_contains_class(library, class_path):
    if library is None:
        return False
    with zipfile.ZipFile(library) as archive:
        return class_path in archive.namelist()


def library_class_contains(library, class_path, marker):
    if library is None:
        return False
    with zipfile.ZipFile(library) as archive:
        try:
            return marker in archive.read(class_path)
        except KeyError:
            return False


def library_capabilities(jar_path):
    """Detect the two features required by the backpressure scenarios."""
    core = embedded_library(jar_path, "event-flow-core-")
    spring = embedded_library(jar_path, "event-flow-spring-")
    transport_wiring = library_class_contains(
        spring,
        "io/github/vovten/eventflow/autoconfig/config/DispatcherConfiguration.class",
        b"TRANSPORT")
    overload_policy = library_contains_class(
        core, "io/github/vovten/eventflow/dispatcher/DispatcherOverloadPolicy.class")
    return transport_wiring, overload_policy
