package io.github.xandoid.javapeppers.aleppo.monitor;

import static io.github.xandoid.javapeppers.aleppo.common.Settings.*;
import io.github.xandoid.javapeppers.aleppo.common.Settings;
import io.github.xandoid.javapeppers.aleppo.common.DataCapsule;
import io.github.xandoid.javapeppers.aleppo.common.RecordCapsule;
import io.github.xandoid.javapeppers.aleppo.writer.FileRecordWriter;
import org.apache.commons.math3.stat.descriptive.DescriptiveStatistics;
import org.apache.commons.math3.stat.descriptive.SummaryStatistics;
import org.apache.logging.log4j.LogManager;

import java.util.Iterator;
import java.util.Properties;
import java.util.TreeMap;

/**
 * Gathers statistics (count, mean, standard deviation, minimum, maximum and
 * so on) for each numeric field, and when the flow ends writes them to the file
 * named by the file setting.
 */
public class FieldStatistics extends MonitorProcess {

    public void done() {
        Iterator<String> i = stats.keySet().iterator();
        StringBuilder sb = new StringBuilder();
        while (i.hasNext()) {
            String key = i.next().toString();
            sb.append("\nStatistics for " + key + "\n");
            if (stats.get(key) instanceof SummaryStatistics) {
                sb.append(stats.get(key).toString());
            } else {
                DescriptiveStatistics temp = (DescriptiveStatistics) stats.get(key);
                sb.append(temp.toString());
                // Now percentiles
                sb.append("10th percentile: " + temp.getPercentile(10.0));
                sb.append("\n25th percentile: " + temp.getPercentile(25.0));
                sb.append("\n75th percentile: " + temp.getPercentile(75.0));
                sb.append("\n90th percentile: " + temp.getPercentile(90.0));
                sb.append("\n\n");
            }
        }
        if (pmap.containsKey("file")) {
            FileRecordWriter fwrtr = new FileRecordWriter();
            // FileRecordWriter.initialize() reads its parameters and properties.
            fwrtr.setPmap(new TreeMap<>());
            fwrtr.setProperties(props != null ? props : new Properties());
            if (fwrtr.initialize(pmap.get("file").toString(), false)) {
                fwrtr.write(sb.toString());
                fwrtr.close();
            } else {
                logger.debug(sb.toString());
            }

        }
    }

    public boolean reset() {
        for (String s : stats.keySet()) {
            String key = s.toString();
            if (stats.get(key) instanceof SummaryStatistics) {
                ((SummaryStatistics) stats.get(key)).clear();
            } else {
                ((DescriptiveStatistics) stats.get(key)).clear();
            }
        }
        return true;
    }

    @Override
    protected boolean doMonitor(RecordCapsule rc) {
        for (int i = 0; i < rc.getFieldCount(); i++) {
            DataCapsule dc = rc.getField(i);
            if (stats.containsKey(dc.getName()) && !dc.isNull()) {
                if (stats.get(dc.getName()) instanceof SummaryStatistics) {
                    ((SummaryStatistics) stats.get(dc.getName())).addValue(Double.valueOf(dc.getData().toString()));
                } else {
                    ((DescriptiveStatistics) stats.get(dc.getName())).addValue(Double.valueOf(dc.getData().toString()));
                }
            }
        }
        return true;
    }

    @Override
    public boolean doInitialization() {
        if (processData != null) {
            initialize(processData);
        }
        return true;
    }

    @Override
    public boolean initialize(RecordCapsule rc) {
        for (int i = 0; i < rc.getFieldCount(); i++) {
            DataCapsule dc = rc.getField(i);

            if (dc.getMetaData("stat_type") != null && dc.getMetaData("stat_type").toString().equalsIgnoreCase("summary")) {
                stats.put(dc.getName(), new SummaryStatistics());
            } else {
                stats.put(dc.getName(), new DescriptiveStatistics());
            }
        }
        return true;
    }

    private static final org.apache.logging.log4j.Logger logger = LogManager.getLogger("FieldStatistics");

    protected TreeMap<String, Object> stats = new TreeMap<>();

    /** The settings this step reads from its element in a dataflow config. */
    @Override
    public Settings settings() {
        return Settings.of(
                optional("file", "the file to write the report to").file());
    }
}
