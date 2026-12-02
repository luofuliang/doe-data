package cn.doitedu.rtmk.common.utils;

import cn.doitedu.rtmk.common.pojo.UserEvent;
import com.alibaba.fastjson.JSONArray;
import com.alibaba.fastjson.JSONObject;
import lombok.extern.slf4j.Slf4j;

import java.util.Map;

@Slf4j
public class UserEventComparator {

    /**
     * 判断用户事件是否满足事件条件参数
     * eventId 不同 -> false；没有属性条件 -> true；
     * 有属性条件但事件 properties 为 null、属性缺失或某个属性条件不满足 -> false
     */
    public static boolean userEventIsEqualParam(UserEvent userEvent, JSONObject eventParam) {
        String eventIdParam = eventParam.getString("eventId");
        if (eventIdParam == null || !eventIdParam.equals(userEvent.getEventId())) {
            return false;
        }

        JSONArray attributeParams = eventParam.getJSONArray("attributeParams");
        if (attributeParams == null || attributeParams.isEmpty()) {
            return true;
        }

        Map<String, String> properties = userEvent.getProperties();
        if (properties == null) {
            return false;
        }

        // 对每一个属性条件进行判断
        for (int j = 0; j < attributeParams.size(); j++) {
            // 取出一个属性参数
            JSONObject attributeParam = attributeParams.getJSONObject(j);

            String paramAttributeName = attributeParam.getString("attributeName");
            String paramCompareType = attributeParam.getString("compareType");
            String paramValue = attributeParam.getString("compareValue");
            String eventAttributeValue = properties.get(paramAttributeName);
            log.debug("比较事件是否匹配条件参数,paramAttributeName:{} , paramCompareType:{} , paramValue:{}," +
                            "eventAttributeValue:{}", paramAttributeName, paramCompareType, paramValue,
                    eventAttributeValue);

            // 事件中缺少该属性，判为不满足
            if (eventAttributeValue == null) {
                return false;
            }

            if (!compareAttribute(eventAttributeValue, paramCompareType, paramValue)) {
                return false;
            }
        }
        return true;
    }

    /**
     * 判断单个属性条件：eventValue compareType paramValue，按字符串字典序比较
     * 未知比较符（含 null）不做限制，返回 true；
     * 已知比较符下 eventValue 或 paramValue 为 null 时，只有 "=" 且两者都为 null 才满足
     */
    public static boolean compareAttribute(String eventValue, String compareType, String paramValue) {
        if (compareType == null) {
            return true;
        }
        switch (compareType) {
            case "=":
            case ">":
            case "<":
            case ">=":
            case "<=":
                break;
            default:
                return true;
        }

        if (eventValue == null || paramValue == null) {
            return "=".equals(compareType) && eventValue == null && paramValue == null;
        }

        int cmp = eventValue.compareTo(paramValue);
        switch (compareType) {
            case "=":
                return eventValue.equals(paramValue);
            case ">":
                return cmp > 0;
            case "<":
                return cmp < 0;
            case ">=":
                return cmp >= 0;
            default: // "<="
                return cmp <= 0;
        }
    }
}
