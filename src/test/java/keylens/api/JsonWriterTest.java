package keylens.api;

import static org.junit.jupiter.api.Assertions.assertEquals;

import org.junit.jupiter.api.Test;

class JsonWriterTest {

    @Test
    void addsCommasBetweenFieldsAndItems() {
        String json = new JsonWriter().beginObject()
                .name("a").value(1)
                .name("list").beginArray()
                .beginObject().name("x").value("y").endObject()
                .beginObject().endObject()
                .value(2)
                .endArray()
                .name("nested").beginObject().name("b").value((String) null).endObject()
                .endObject()
                .toString();
        assertEquals("{\"a\":1,\"list\":[{\"x\":\"y\"},{},2],\"nested\":{\"b\":null}}", json);
    }

    @Test
    void escapesWhatJsonStringsCantHold() {
        String json = new JsonWriter().value("say \"hi\"\\ \n\r\t \u0001 \u007f é   ").toString();
        assertEquals("\"say \\\"hi\\\"\\\\ \\n\\r\\t \\u0001 \u007f é \\u2028\\u2029\"", json);
    }

    @Test
    void writesDecimalsWithoutTrailingZeros() {
        assertEquals("[0.667,2,0,1234.5,100,null,null,null]", new JsonWriter().beginArray()
                .value(2.0 / 3, 3)
                .value(2.0, 3)
                .value(0.0, 4)
                .value(1234.5, 1)
                .value(100.0, 0)
                .value(Double.NaN, 4)
                .value(Double.POSITIVE_INFINITY, 4)
                .value(Double.NEGATIVE_INFINITY, 4)
                .endArray().toString());
    }
}
