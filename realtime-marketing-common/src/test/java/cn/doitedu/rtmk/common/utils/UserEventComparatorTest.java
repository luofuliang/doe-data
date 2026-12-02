package cn.doitedu.rtmk.common.utils;

import cn.doitedu.rtmk.common.pojo.UserEvent;
import com.alibaba.fastjson.JSONArray;
import com.alibaba.fastjson.JSONObject;
import com.pholser.junit.quickcheck.Property;
import com.pholser.junit.quickcheck.runner.JUnitQuickcheck;
import org.junit.Test;
import org.junit.runner.RunWith;

import java.util.HashMap;
import java.util.Map;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;

@RunWith(JUnitQuickcheck.class)
public class UserEventComparatorTest {

    // ---------- 辅助方法 ----------

    private static Map<String, String> props(String... kv) {
        Map<String, String> m = new HashMap<>();
        for (int i = 0; i < kv.length; i += 2) {
            m.put(kv[i], kv[i + 1]);
        }
        return m;
    }

    private static UserEvent event(String eventId, Map<String, String> properties) {
        return new UserEvent(1, eventId, properties, 1000L);
    }

    private static JSONObject attr(String name, String compareType, String value) {
        JSONObject a = new JSONObject();
        a.put("attributeName", name);
        a.put("compareType", compareType);
        a.put("compareValue", value);
        return a;
    }

    private static JSONObject param(String eventId, JSONObject... attrs) {
        JSONObject p = new JSONObject();
        p.put("eventId", eventId);
        JSONArray arr = new JSONArray();
        for (JSONObject a : attrs) {
            arr.add(a);
        }
        p.put("attributeParams", arr);
        return p;
    }

    private static boolean match(String eventValue, String compareType, String paramValue) {
        return UserEventComparator.userEventIsEqualParam(
                event("e1", props("p1", eventValue)),
                param("e1", attr("p1", compareType, paramValue)));
    }

    // ---------- 示例测试：需求 8.1 ~ 8.5 ----------

    @Test
    public void greaterThan_onlyWhenEventValueIsGreater() { // 8.1
        assertTrue(match("5", ">", "3"));
        assertFalse(match("3", ">", "5"));
        assertFalse(match("3", ">", "3"));
    }

    @Test
    public void lessThan_onlyWhenEventValueIsLess() { // 8.2
        assertTrue(match("3", "<", "5"));
        assertFalse(match("5", "<", "3"));
        assertFalse(match("3", "<", "3"));
    }

    @Test
    public void greaterOrEqual() { // 8.3
        assertTrue(match("5", ">=", "3"));
        assertTrue(match("3", ">=", "3"));
        assertFalse(match("3", ">=", "5"));
    }

    @Test
    public void lessOrEqual() { // 8.4
        assertTrue(match("3", "<=", "5"));
        assertTrue(match("3", "<=", "3"));
        assertFalse(match("5", "<=", "3"));
    }

    @Test
    public void equal() { // 8.5
        assertTrue(match("abc", "=", "abc"));
        assertFalse(match("abc", "=", "abd"));
    }

    @Test
    public void comparisonIsLexicographic() {
        // 仍按字符串字典序比较："10" < "9"
        assertFalse(match("10", ">", "9"));
        assertTrue(match("10", "<", "9"));
    }

    // ---------- 示例测试：需求 8.6 ~ 8.10 ----------

    @Test
    public void missingAttribute_returnsFalse() { // 8.6
        assertFalse(UserEventComparator.userEventIsEqualParam(
                event("e1", props("other", "1")),
                param("e1", attr("p1", "=", "1"))));
    }

    @Test
    public void nullProperties_withAttributeParams_returnsFalse() { // 8.7
        assertFalse(UserEventComparator.userEventIsEqualParam(
                event("e1", null),
                param("e1", attr("p1", "=", "1"))));
    }

    @Test
    public void allAttributesSatisfied_returnsTrue() { // 8.8
        assertTrue(UserEventComparator.userEventIsEqualParam(
                event("e1", props("p1", "5", "p2", "b")),
                param("e1", attr("p1", ">", "3"), attr("p2", "=", "b"))));
    }

    @Test
    public void oneAttributeNotSatisfied_returnsFalse() {
        assertFalse(UserEventComparator.userEventIsEqualParam(
                event("e1", props("p1", "5", "p2", "b")),
                param("e1", attr("p1", ">", "3"), attr("p2", "=", "c"))));
    }

    @Test
    public void differentEventId_returnsFalse() { // 8.9
        assertFalse(UserEventComparator.userEventIsEqualParam(
                event("e2", props("p1", "5")),
                param("e1", attr("p1", ">", "3"))));
        assertFalse(UserEventComparator.userEventIsEqualParam(
                event("e2", null), param("e1")));
    }

    @Test
    public void emptyOrAbsentAttributeParams_returnsTrue() { // 8.10
        assertTrue(UserEventComparator.userEventIsEqualParam(
                event("e1", null), param("e1")));

        JSONObject noAttrs = new JSONObject();
        noAttrs.put("eventId", "e1");
        assertTrue(UserEventComparator.userEventIsEqualParam(
                event("e1", props("p1", "x")), noAttrs));
    }

    @Test
    public void compareAttribute_nullParamValue_returnsFalse() {
        assertFalse(UserEventComparator.compareAttribute("a", ">", null));
        assertFalse(UserEventComparator.compareAttribute("a", "=", null));
    }

    @Test
    public void compareAttribute_unknownCompareType_returnsTrue() {
        assertTrue(UserEventComparator.compareAttribute("a", "!=", "a"));
        assertTrue(UserEventComparator.compareAttribute("a", null, "b"));
    }

    // ---------- 性质测试 ----------

    /**
     * Property 5: 比较器对称性
     * **Validates: Requirements 8.1, 8.2, 8.11**
     */
    @Property(trials = 100)
    public void symmetry(String a, String b) {
        assertEquals(UserEventComparator.compareAttribute(a, ">", b),
                UserEventComparator.compareAttribute(b, "<", a));
        assertEquals(UserEventComparator.compareAttribute(a, ">=", b),
                UserEventComparator.compareAttribute(b, "<=", a));
    }

    /**
     * Property 6: 比较器与 compareTo 一致
     * **Validates: Requirements 8.1, 8.2, 8.3, 8.4, 8.5**
     */
    @Property(trials = 100)
    public void consistentWithCompareTo(String a, String b) {
        int cmp = a.compareTo(b);
        assertEquals(cmp > 0, UserEventComparator.compareAttribute(a, ">", b));
        assertEquals(cmp < 0, UserEventComparator.compareAttribute(a, "<", b));
        assertEquals(cmp >= 0, UserEventComparator.compareAttribute(a, ">=", b));
        assertEquals(cmp <= 0, UserEventComparator.compareAttribute(a, "<=", b));
        assertEquals(a.equals(b), UserEventComparator.compareAttribute(a, "=", b));
        // 自身比较时等号成立
        assertTrue(UserEventComparator.compareAttribute(a, "=", a));
    }
}
