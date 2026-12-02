package cn.doitedu.rtdw.utils;

import cn.doitedu.rtdw.etl.pojo.EventBean;
import com.alibaba.fastjson.JSON;
import com.pholser.junit.quickcheck.Property;
import com.pholser.junit.quickcheck.runner.JUnitQuickcheck;
import org.junit.Test;
import org.junit.runner.RunWith;

import java.util.HashMap;
import java.util.Map;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertSame;
import static org.junit.Assert.assertTrue;

/**
 * EventBeanUtils 的示例测试和性质测试
 */
@RunWith(JUnitQuickcheck.class)
public class EventBeanUtilsTest {

    // ---------- 示例测试 ----------

    @Test
    public void parseProps_null_returnsEmptyMap() {
        Map<String, String> props = EventBeanUtils.parseProps(null);
        assertNotNull(props);
        assertTrue(props.isEmpty());
    }

    @Test
    public void parseProps_blank_returnsEmptyMap() {
        assertTrue(EventBeanUtils.parseProps("").isEmpty());
        assertTrue(EventBeanUtils.parseProps("   ").isEmpty());
    }

    @Test
    public void parseProps_jsonArray_returnsEmptyMap() {
        assertTrue(EventBeanUtils.parseProps("[{\"pageId\":\"p1\"}]").isEmpty());
    }

    @Test
    public void parseProps_invalidJson_returnsEmptyMap() {
        assertTrue(EventBeanUtils.parseProps("{\"pageId\":").isEmpty());
        assertTrue(EventBeanUtils.parseProps("not json").isEmpty());
        assertTrue(EventBeanUtils.parseProps("123").isEmpty());
    }

    @Test
    public void restoreProperties_nullProperties_validPropsJson_restored() {
        EventBean bean = new EventBean();
        bean.setPropsJson("{\"pageId\":\"p1\",\"itemId\":\"i9\"}");

        EventBeanUtils.restoreProperties(bean);

        Map<String, String> expected = new HashMap<>();
        expected.put("pageId", "p1");
        expected.put("itemId", "i9");
        assertEquals(expected, bean.getProperties());
    }

    @Test
    public void restoreProperties_nullProperties_invalidPropsJson_emptyMap() {
        EventBean bean = new EventBean();
        bean.setPropsJson("oops");
        EventBeanUtils.restoreProperties(bean);
        assertNotNull(bean.getProperties());
        assertTrue(bean.getProperties().isEmpty());

        EventBean bean2 = new EventBean();
        EventBeanUtils.restoreProperties(bean2);
        assertNotNull(bean2.getProperties());
        assertTrue(bean2.getProperties().isEmpty());
    }

    @Test
    public void restoreProperties_existingProperties_kept() {
        Map<String, String> props = new HashMap<>();
        props.put("pageId", "original");
        EventBean bean = new EventBean();
        bean.setProperties(props);
        bean.setPropsJson("{\"pageId\":\"other\"}");

        EventBean result = EventBeanUtils.restoreProperties(bean);

        assertSame(bean, result);
        assertSame(props, bean.getProperties());
        assertEquals("original", bean.getProperties().get("pageId"));
    }

    @Test
    public void restoreProperties_nullBean_returnsNull() {
        assertNull(EventBeanUtils.restoreProperties(null));
    }

    // ---------- 性质测试 ----------

    /**
     * Property 3: propsJson 往返
     * **Validates: Requirements 6.2, 6.5**
     */
    @Property(trials = 100)
    public void propsJsonRoundTrip(HashMap<String, String> m) {
        String json = JSON.toJSONString(m);
        assertEquals(m, EventBeanUtils.parseProps(json));
    }

    /**
     * Property 4: restoreProperties 不覆盖已有值
     * **Validates: Requirements 6.2, 6.4**
     */
    @Property(trials = 100)
    public void restoreDoesNotOverrideExisting(HashMap<String, String> props, HashMap<String, String> other) {
        EventBean bean = new EventBean();
        bean.setProperties(props);
        bean.setPropsJson(JSON.toJSONString(other));
        Map<String, String> before = new HashMap<>(props);

        EventBean result = EventBeanUtils.restoreProperties(bean);

        assertSame(bean, result);
        assertSame(props, bean.getProperties());
        assertEquals(before, bean.getProperties());
    }
}
