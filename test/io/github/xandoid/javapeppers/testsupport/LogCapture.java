package io.github.xandoid.javapeppers.testsupport;

import org.apache.logging.log4j.Level;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.core.LogEvent;
import org.apache.logging.log4j.core.LoggerContext;
import org.apache.logging.log4j.core.appender.AbstractAppender;
import org.apache.logging.log4j.core.config.Configuration;
import org.apache.logging.log4j.core.config.LoggerConfig;
import org.apache.logging.log4j.core.config.Property;

import java.util.List;
import java.util.UUID;
import java.util.concurrent.CopyOnWriteArrayList;

/**
 * Captures the messages logged to one named logger, at every level, for the
 * duration of a test. Use with try-with-resources:
 * <pre>
 * try (LogCapture log = LogCapture.of("ProcessLauncher")) {
 *     ...
 *     assertTrue(log.messages().contains("..."));
 * }
 * </pre>
 */
public final class LogCapture implements AutoCloseable {

    private final List<String> messages = new CopyOnWriteArrayList<>();
    private final List<String> errors = new CopyOnWriteArrayList<>();
    private final LoggerContext context;
    private final String loggerName;
    private final AbstractAppender appender;

    private LogCapture(String loggerName) {
        this.loggerName = loggerName;
        this.context = (LoggerContext) LogManager.getContext(false);
        this.appender = new AbstractAppender("capture-" + UUID.randomUUID(), null, null, true, Property.EMPTY_ARRAY) {
            @Override
            public void append(LogEvent event) {
                messages.add(event.getMessage().getFormattedMessage());
                if (event.getLevel().isMoreSpecificThan(Level.ERROR)) {
                    errors.add(event.getMessage().getFormattedMessage());
                }
            }
        };
        appender.start();

        Configuration config = context.getConfiguration();
        LoggerConfig loggerConfig = LoggerConfig.newBuilder()
                .withLoggerName(loggerName)
                .withLevel(Level.ALL)
                .withAdditivity(false)
                .withConfig(config)
                .build();
        loggerConfig.addAppender(appender, Level.ALL, null);
        config.addLogger(loggerName, loggerConfig);
        context.updateLoggers();
    }

    public static LogCapture of(String loggerName) {
        return new LogCapture(loggerName);
    }

    public List<String> messages() {
        return List.copyOf(messages);
    }

    /** The messages logged at ERROR level or above. */
    public List<String> errors() {
        return List.copyOf(errors);
    }

    @Override
    public void close() {
        context.getConfiguration().removeLogger(loggerName);
        context.updateLoggers();
        appender.stop();
    }
}
