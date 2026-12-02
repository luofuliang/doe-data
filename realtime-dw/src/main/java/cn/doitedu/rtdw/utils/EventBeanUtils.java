package cn.doitedu.rtdw.utils;

import cn.doitedu.rtdw.etl.pojo.EventBean;
import com.alibaba.fastjson.JSON;
import com.alibaba.fastjson.TypeReference;

import java.util.HashMap;
import java.util.Map;

/**
 * EventBean 相关的工具方法，不依赖外部组件。
 *
 * 预处理作业写入 Kafka 的明细中，properties 被序列化到 propsJson 字段（Doris 不支持 Map 类型），
 * 下游作业从 Kafka 解析出 EventBean 后，需要用本类把 propsJson 还原为 properties。
 */
public class EventBeanUtils {

    /**
     * 把 JSON 对象字符串解析成 Map。
     * null、空白、不是 JSON 对象（如数组、数字）或解析失败时返回空 Map，不抛异常。
     */
    public static Map<String, String> parseProps(String propsJson) {
        if (propsJson == null) {
            return new HashMap<>();
        }
        String trimmed = propsJson.trim();
        if (!trimmed.startsWith("{")) {
            return new HashMap<>();
        }
        try {
            HashMap<String, String> props = JSON.parseObject(trimmed, new TypeReference<HashMap<String, String>>() {
            });
            return props == null ? new HashMap<>() : props;
        } catch (Exception e) {
            return new HashMap<>();
        }
    }

    /**
     * properties 为 null 时从 propsJson 还原；不为 null 时保持原值。
     *
     * @return 传入的同一个 bean；bean 为 null 时返回 null
     */
    public static EventBean restoreProperties(EventBean bean) {
        if (bean == null) {
            return null;
        }
        if (bean.getProperties() == null) {
            bean.setProperties(parseProps(bean.getPropsJson()));
        }
        return bean;
    }
}
