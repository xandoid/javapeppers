package io.github.xandoid.catalogexample;

import io.github.xandoid.javapeppers.aleppo.common.Settings;
import io.github.xandoid.javapeppers.aleppo.writer.NullWriter;

import static io.github.xandoid.javapeppers.aleppo.common.Settings.optional;

/** A writer from outside the library's packages, for ComponentCatalogTest. */
public class ExampleWriter extends NullWriter {

    @Override
    public Settings settings() {
        return Settings.of(optional("level", "how loud").oneOf("quiet", "loud"));
    }
}
