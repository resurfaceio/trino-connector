// © 2016-2025 Graylog, Inc.

package io.resurface.trino.connector;

import io.trino.spi.block.Block;
import io.trino.spi.block.BlockBuilder;
import io.trino.spi.function.GroupedAccumulatorState;
import io.trino.spi.type.MapType;
import io.trino.spi.type.TypeOperators;
import org.testng.annotations.Test;

import java.util.Map;

import static io.airlift.slice.Slices.utf8Slice;
import static io.trino.spi.type.DoubleType.DOUBLE;
import static io.trino.spi.type.VarcharType.VARCHAR;
import static io.trino.testing.TestingConnectorSession.SESSION;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertTrue;

public class TestHistosum {

    private static final MapType RESULT_TYPE = new MapType(VARCHAR, DOUBLE, new TypeOperators());
    private final HistosumStateFactory factory = new HistosumStateFactory();

    @Test
    public void testSumByKey() {
        HistosumState state = factory.createSingleState();
        assertOutput(state, Map.of());

        Histosum.input(state, utf8Slice("a"), 3.5);
        Histosum.input(state, utf8Slice("b"), -2.0);
        Histosum.input(state, utf8Slice("a"), -1.25);
        Histosum.input(state, utf8Slice("b"), 2.0);
        assertOutput(state, Map.of("a", 2.25, "b", 0.0));
    }

    @Test
    public void testCombinePartialSums() {
        HistosumState left = factory.createSingleState();
        Histosum.input(left, utf8Slice("a"), 1.0);
        Histosum.input(left, utf8Slice("b"), 2.5);
        HistosumState right = factory.createSingleState();
        Histosum.input(right, utf8Slice("b"), -0.5);
        Histosum.input(right, utf8Slice("c"), 3.0);

        Histosum.combine(left, right);
        assertOutput(left, Map.of("a", 1.0, "b", 2.0, "c", 3.0));
    }

    @Test
    public void testIndependentGroups() {
        HistosumState state = factory.createGroupedState();
        GroupedAccumulatorState groups = (GroupedAccumulatorState) state;
        groups.ensureCapacity(2);
        groups.setGroupId(0);
        Histosum.input(state, utf8Slice("a"), 1.0);
        groups.setGroupId(1);
        Histosum.input(state, utf8Slice("a"), 4.0);
        groups.setGroupId(0);
        Histosum.input(state, utf8Slice("a"), 2.0);

        assertOutput(state, Map.of("a", 3.0));
        groups.setGroupId(1);
        assertOutput(state, Map.of("a", 4.0));
    }

    @Test
    public void testCombineWithEmptyGroup() {
        HistosumState state = factory.createSingleState();
        Histosum.input(state, utf8Slice("a"), 1.5);
        HistosumState empty = factory.createGroupedState();
        GroupedAccumulatorState groups = (GroupedAccumulatorState) empty;
        groups.ensureCapacity(1);
        groups.setGroupId(0);
        assertOutput(empty, null);

        Histosum.combine(state, empty);
        assertOutput(state, Map.of("a", 1.5));
        Histosum.combine(empty, state);
        assertOutput(empty, Map.of("a", 1.5));
    }

    @Test
    public void testSerializedPartialSums() {
        HistosumState state = factory.createGroupedState();
        GroupedAccumulatorState groups = (GroupedAccumulatorState) state;
        groups.ensureCapacity(2);
        HistosumStateSerializer serializer = new HistosumStateSerializer();
        BlockBuilder partials = serializer.getSerializedType().createBlockBuilder(null, 2);

        groups.setGroupId(0);
        serializer.serialize(state, partials);

        groups.setGroupId(1);
        String key = "雪 \"quoted\"\\path\n";
        Histosum.input(state, utf8Slice(key), 1.25);
        Histosum.input(state, utf8Slice(""), -2.0);
        serializer.serialize(state, partials);
        Block block = partials.build();
        assertTrue(block.isNull(0));

        HistosumState restored = factory.createSingleState();
        serializer.deserialize(block, 1, restored);
        assertOutput(restored, Map.of(key, 1.25, "", -2.0));
    }

    private static void assertOutput(HistosumState state, Map<String, Double> expected) {
        BlockBuilder out = RESULT_TYPE.createBlockBuilder(null, 1);
        Histosum.output(state, out);
        assertEquals(out.getPositionCount(), 1);
        assertEquals(RESULT_TYPE.getObjectValue(SESSION, out.build(), 0), expected);
    }

}
