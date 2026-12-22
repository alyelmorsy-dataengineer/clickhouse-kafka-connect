package com.clickhouse.kafka.connect.sink.db;

import com.clickhouse.kafka.connect.sink.ClickHouseSinkConfig;
import com.clickhouse.kafka.connect.sink.data.Data;
import com.clickhouse.kafka.connect.sink.db.mapping.Column;
import com.clickhouse.kafka.connect.util.jmx.SinkTaskStatistics;
import org.apache.kafka.connect.data.Schema;
import org.junit.jupiter.api.Test;

import java.io.ByteArrayOutputStream;
import java.lang.reflect.Field;
import java.nio.charset.StandardCharsets;
import java.util.HashMap;
import java.util.Map;

import static com.clickhouse.kafka.connect.sink.helper.ClickHouseTestHelpers.newDescriptor;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

/**
 * A NULL landing in a JSON/Nullable(JSON) column (e.g. a Debezium JSONB source column with an
 * actual NULL value) used to NPE in doWriteColValue's JSON case, which cast value.getObject()
 * to String and called .getBytes() on it without a null check - unlike every other type case,
 * which writes the null marker explicitly. No live ClickHouse instance needed - this only
 * exercises RowBinary serialization.
 */
public class ClickHouseWriterJsonNullTest {

    private static ClickHouseWriter writerWithJsonAsStringSetting() throws Exception {
        Map<String, String> props = new HashMap<>();
        props.put(ClickHouseSinkConfig.CLICKHOUSE_SETTINGS, "input_format_binary_read_json_as_string=1");
        ClickHouseWriter writer = new ClickHouseWriter(new SinkTaskStatistics(0));
        Field cscField = ClickHouseWriter.class.getDeclaredField("csc");
        cscField.setAccessible(true);
        cscField.set(writer, new ClickHouseSinkConfig(props));
        return writer;
    }

    @Test
    public void nullValueIntoNullableJsonColumnWritesNullMarker() throws Exception {
        ClickHouseWriter writer = writerWithJsonAsStringSetting();
        Column column = Column.extractColumn(newDescriptor("myJson", "Nullable(JSON)"));

        ByteArrayOutputStream out = new ByteArrayOutputStream();
        writer.doWriteColValue(column, out, new Data(Schema.OPTIONAL_STRING_SCHEMA, null), false);

        assertArrayEquals(new byte[]{1}, out.toByteArray());
    }

    @Test
    public void nullValueIntoNonNullableJsonColumnThrowsInsteadOfNpe() throws Exception {
        ClickHouseWriter writer = writerWithJsonAsStringSetting();
        Column column = Column.extractColumn(newDescriptor("myJson", "JSON"));

        ByteArrayOutputStream out = new ByteArrayOutputStream();
        RuntimeException ex = assertThrows(RuntimeException.class, () ->
                writer.doWriteCol(new Data(Schema.OPTIONAL_STRING_SCHEMA, null), true, column, out, false));

        assertEquals("An attempt to write null into not nullable column 'myJson'", ex.getMessage());
    }

    @Test
    public void nonNullValueIntoNullableJsonColumnIsStillWrittenCorrectly() throws Exception {
        ClickHouseWriter writer = writerWithJsonAsStringSetting();
        Column column = Column.extractColumn(newDescriptor("myJson", "Nullable(JSON)"));
        String json = "{\"a\":1}";

        ByteArrayOutputStream out = new ByteArrayOutputStream();
        writer.doWriteColValue(column, out, new Data(Schema.OPTIONAL_STRING_SCHEMA, json), false);

        byte[] bytes = out.toByteArray();
        assertEquals(json.getBytes(StandardCharsets.UTF_8).length, bytes[0] & 0xFF);
        assertEquals(json, new String(bytes, 1, bytes.length - 1, StandardCharsets.UTF_8));
    }
}
