package cn.doitedu.rtdw.utils;

import com.alibaba.fastjson.JSONArray;
import com.alibaba.fastjson.JSONObject;
import com.pholser.junit.quickcheck.Property;
import com.pholser.junit.quickcheck.runner.JUnitQuickcheck;
import org.junit.Test;
import org.junit.runner.RunWith;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertTrue;

/**
 * GuidUtils.updateBindWeights 的示例测试和性质测试
 */
@RunWith(JUnitQuickcheck.class)
public class GuidUtilsBindWeightTest {

    private static final float EPS = 1e-4f;

    private static JSONObject record(String account, float weight, long userId, long registerTime) {
        JSONObject obj = new JSONObject();
        obj.put("account", account);
        obj.put("weight", weight);
        obj.put("user_id", userId);
        obj.put("register_time", registerTime);
        return obj;
    }

    private static void assertWeight(float expected, float actual) {
        float tolerance = Math.max(EPS, Math.abs(expected) * EPS);
        assertEquals(expected, actual, tolerance);
    }

    private static Map<String, JSONObject> byAccount(JSONArray arr) {
        Map<String, JSONObject> map = new HashMap<>();
        for (int i = 0; i < arr.size(); i++) {
            JSONObject obj = arr.getJSONObject(i);
            map.put(obj.getString("account"), obj);
        }
        return map;
    }

    // ---------------- 示例测试 ----------------

    @Test
    public void nullExistingReturnsSingleRecordWithWeight100() {
        JSONArray result = GuidUtils.updateBindWeights(null, "zs", 120L, 17632487346L);

        assertEquals(1, result.size());
        JSONObject obj = result.getJSONObject(0);
        assertEquals("zs", obj.getString("account"));
        assertWeight(100f, obj.getFloatValue("weight"));
        assertEquals(120L, obj.getLongValue("user_id"));
        assertEquals(17632487346L, obj.getLongValue("register_time"));
    }

    @Test
    public void emptyExistingReturnsSingleRecordWithWeight100() {
        JSONArray existing = new JSONArray();
        JSONArray result = GuidUtils.updateBindWeights(existing, "zs", 120L, 1000L);

        assertEquals(1, result.size());
        assertEquals("zs", result.getJSONObject(0).getString("account"));
        assertWeight(100f, result.getJSONObject(0).getFloatValue("weight"));
        assertTrue(existing.isEmpty());
    }

    @Test
    public void existingContainsAccountIncrementsItAndDecaysOthers() {
        JSONArray existing = new JSONArray();
        existing.add(record("zs", 100f, 1L, 10L));
        existing.add(record("ls", 50f, 2L, 20L));
        String before = existing.toJSONString();

        JSONArray result = GuidUtils.updateBindWeights(existing, "zs", 1L, 10L);

        assertEquals(2, result.size());
        Map<String, JSONObject> map = byAccount(result);
        assertWeight(101f, map.get("zs").getFloatValue("weight"));
        assertWeight(45f, map.get("ls").getFloatValue("weight"));
        assertEquals(2L, map.get("ls").getLongValue("user_id"));
        assertEquals(before, existing.toJSONString());
    }

    @Test
    public void existingWithoutAccountDecaysOthersAndAppendsNewAccount() {
        JSONArray existing = new JSONArray();
        existing.add(record("zs", 100f, 1L, 10L));
        existing.add(record("ls", 50f, 2L, 20L));
        String before = existing.toJSONString();

        JSONArray result = GuidUtils.updateBindWeights(existing, "ww", 3L, 30L);

        assertEquals(3, result.size());
        Map<String, JSONObject> map = byAccount(result);
        assertWeight(90f, map.get("zs").getFloatValue("weight"));
        assertWeight(45f, map.get("ls").getFloatValue("weight"));
        JSONObject ww = map.get("ww");
        assertNotNull(ww);
        assertWeight(100f, ww.getFloatValue("weight"));
        assertEquals(3L, ww.getLongValue("user_id"));
        assertEquals(30L, ww.getLongValue("register_time"));
        assertEquals(before, existing.toJSONString());
    }

    // ---------------- 性质测试 ----------------

    /** 由生成的账号名和权重构造账号互不相同的绑定数组 */
    private static JSONArray buildExisting(List<String> accounts, List<Integer> weights) {
        LinkedHashSet<String> distinct = new LinkedHashSet<>();
        for (String a : accounts) {
            if (a != null) distinct.add(a);
        }
        JSONArray arr = new JSONArray();
        int i = 0;
        for (String a : distinct) {
            int w = weights.isEmpty() ? 100 : weights.get(i % weights.size());
            arr.add(record(a, Math.abs(w % 10000), i, 1000L + i));
            i++;
        }
        return arr;
    }

    /** pickExisting 为 true 且数组非空时，从已有账号中选当前账号，否则用生成的账号 */
    private static String chooseLogin(JSONArray existing, String candidate, boolean pickExisting, int index) {
        if (pickExisting && !existing.isEmpty()) {
            return existing.getJSONObject(Math.abs(index % existing.size())).getString("account");
        }
        return candidate == null ? "" : candidate;
    }

    /**
     * Property 1: 绑定列表中账号唯一
     * <p>
     * **Validates: Requirements 5.3, 5.4**
     */
    @Property(trials = 100)
    public void accountsAreUniqueAndLoginAccountPresent(List<String> accounts, List<Integer> weights,
                                                         String candidate, boolean pickExisting, int index) {
        JSONArray existing = buildExisting(accounts, weights);
        String login = chooseLogin(existing, candidate, pickExisting, index);
        String before = existing.toJSONString();

        JSONArray result = GuidUtils.updateBindWeights(existing, login, 7L, 77L);

        List<String> resultAccounts = new ArrayList<>();
        for (int i = 0; i < result.size(); i++) {
            resultAccounts.add(result.getJSONObject(i).getString("account"));
        }
        assertEquals("账号应唯一: " + resultAccounts,
                resultAccounts.size(), new LinkedHashSet<>(resultAccounts).size());
        assertTrue("当前账号应在结果中", resultAccounts.contains(login));
        assertEquals("入参不应被修改", before, existing.toJSONString());
    }

    /**
     * Property 2: 权重更新规则
     * <p>
     * **Validates: Requirements 5.1, 5.2, 5.3**
     */
    @Property(trials = 100)
    public void weightsFollowUpdateRule(List<String> accounts, List<Integer> weights,
                                        String candidate, boolean pickExisting, int index) {
        JSONArray existing = buildExisting(accounts, weights);
        String login = chooseLogin(existing, candidate, pickExisting, index);
        String before = existing.toJSONString();

        Map<String, JSONObject> origin = byAccount(existing);
        boolean loginExisted = origin.containsKey(login);

        JSONArray result = GuidUtils.updateBindWeights(existing, login, 7L, 77L);

        assertEquals(loginExisted ? existing.size() : existing.size() + 1, result.size());

        Map<String, JSONObject> updated = byAccount(result);
        for (Map.Entry<String, JSONObject> e : origin.entrySet()) {
            float oldWeight = e.getValue().getFloatValue("weight");
            float newWeight = updated.get(e.getKey()).getFloatValue("weight");
            if (e.getKey().equals(login)) {
                assertWeight(oldWeight + 1, newWeight);
            } else {
                assertWeight((float) (oldWeight * 0.9), newWeight);
            }
        }
        if (!loginExisted) {
            JSONObject added = updated.get(login);
            assertWeight(100f, added.getFloatValue("weight"));
            assertEquals(7L, added.getLongValue("user_id"));
            assertEquals(77L, added.getLongValue("register_time"));
        }
        assertFalse(result == existing);
        assertEquals("入参不应被修改", before, existing.toJSONString());
    }
}
