package cn.doitedu.rtdw.utils;

import cn.doitedu.rtdw.etl.pojo.DeviceAccountBindInfo;
import com.alibaba.fastjson.JSON;
import com.alibaba.fastjson.JSONArray;
import com.alibaba.fastjson.JSONObject;
import org.apache.flink.api.java.tuple.Tuple2;
import org.apache.hadoop.hbase.client.Get;
import org.apache.hadoop.hbase.client.Put;
import org.apache.hadoop.hbase.client.Result;
import org.apache.hadoop.hbase.client.Table;
import org.apache.hadoop.hbase.util.Bytes;

import java.io.IOException;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Set;

public class GuidUtils {


    public static Tuple2<Long, Long> getUserIdFromMysql(PreparedStatement preparedStatement, String account) throws SQLException {
        // 如果在缓存中没有找到user_id,,则去mysql中查询它的user_id
        preparedStatement.setString(1, account);
        ResultSet resultSet = preparedStatement.executeQuery();

        long userId = -1;
        long register_time = -1;
        while (resultSet.next()) {
            userId = resultSet.getLong("id");
            register_time = resultSet.getTimestamp("register_time").getTime();
        }
        return Tuple2.of(userId, register_time);
    }


    /**
     * hbase中的  设备账号绑定权重表结构
     * -------------------------------------------------------------------------------------------
     * rk        |      f:q                                                                       |
     * --------------------------------------------------------------------------------------------
     * dev01     | [{"account":"zs","weight":100,"user_id":120,"register_time":17632487346}]      |
     * --------------------------------------------------------------------------------------------
     */
    public static JSONArray getDeviceAccountBindInfo(Table table, String deviceId) throws IOException {
        Result result = table.get(new Get(Bytes.toBytes(deviceId)));
        byte[] value = result.getValue(Bytes.toBytes("f"), Bytes.toBytes("q"));
        if (value != null) {
            return JSON.parseArray(new String(value));
        } else {
            return null;
        }
    }


    /**
     * 设备账号绑定权重更新处理
     *
     * @param toIncAccount
     * @param deviceId
     * @param table
     * @throws IOException
     */
    public static void deviceAccountBindWeightHandle(String toIncAccount, String deviceId, Table table, long userId,
                                                     long registerTime) throws IOException {

        // 读 hbase 中目标设备已有的绑定账号权重信息 -> 计算新的权重列表 -> 写回 hbase
        JSONArray updated = updateBindWeights(getDeviceAccountBindInfo(table, deviceId), toIncAccount, userId, registerTime);
        Put put = new Put(Bytes.toBytes(deviceId));
        put.addColumn(Bytes.toBytes("f"), Bytes.toBytes("q"), Bytes.toBytes(updated.toJSONString()));
        table.put(put);

    }


    /**
     * 根据一次登录事件更新设备的绑定权重列表，不访问外部存储。
     * <p>
     * 规则：
     * 1. existing 为 null 或空：返回只含当前账号的数组，weight=100
     * 2. existing 包含当前账号：当前账号 weight+1，其他账号 weight×0.9
     * 3. existing 不包含当前账号：其他账号 weight×0.9，并追加当前账号，weight=100
     * <p>
     * 同一账号在 existing 中重复出现时只保留第一条。
     *
     * @param existing     设备已有的绑定记录，可以为 null
     * @param account      本次登录的账号
     * @param userId       本次登录账号的 user_id
     * @param registerTime 本次登录账号的注册时间
     * @return 新的绑定记录数组（不修改入参）
     */
    public static JSONArray updateBindWeights(JSONArray existing, String account, long userId, long registerTime) {
        JSONArray result = new JSONArray();
        boolean found = false;

        if (existing != null) {
            Set<String> seenAccounts = new HashSet<>();
            for (int i = 0; i < existing.size(); i++) {
                JSONObject origin = existing.getJSONObject(i);
                if (origin == null) continue;

                String acc = origin.getString("account");
                // 重复账号只保留第一条
                if (!seenAccounts.add(acc)) continue;

                // 拷贝元素，避免修改入参
                JSONObject copy = new JSONObject(new HashMap<>(origin));
                float oldWeight = origin.getFloatValue("weight");

                if (account.equals(acc)) {
                    // 增加权重
                    copy.put("weight", oldWeight + 1);
                    found = true;
                } else {
                    // 衰减权重
                    copy.put("weight", (float) (oldWeight * 0.9));
                }
                result.add(copy);
            }
        }

        if (!found) {
            // [{"account":"zs","weight":100,"user_id":120,"register_time":17632487346}]
            JSONObject newRecord = new JSONObject();
            newRecord.put("account", account);
            newRecord.put("weight", 100f);
            newRecord.put("user_id", userId);
            newRecord.put("register_time", registerTime);
            result.add(newRecord);
        }

        return result;
    }


    /**
     * 查找一个设备的绑定权重最大的账号信息
     *
     * @param table
     * @param deviceId
     * @return
     * @throws IOException
     */
    public static DeviceAccountBindInfo getMaxBindWeigtAccountInfo(Table table, String deviceId) throws IOException {

        // 找出该设备的所有绑定账号信息
        JSONArray bindInfos = getDeviceAccountBindInfo(table, deviceId);

        // 如果在hbase中没有找到该设备的任何绑定账号信息，直接返回null值
        if (bindInfos == null || bindInfos.size() < 1) return null;

        // 将json数组转成javabean的List
        ArrayList<DeviceAccountBindInfo> lst = new ArrayList<>();

        for (int i = 0; i < bindInfos.size(); i++) {
            // {"account":"zs","weight":100,"user_id":120,"register_time":17632487346}
            JSONObject jsonObject = bindInfos.getJSONObject(i);
            String account = jsonObject.getString("account");
            Float weight = jsonObject.getFloat("weight");
            Long userId = jsonObject.getLong("user_id");
            Long registerTime = jsonObject.getLong("register_time");

            lst.add(new DeviceAccountBindInfo(deviceId, account, weight, userId, registerTime));
        }


        // 按权重降序排序，按注册时间倒序排序
        lst.sort(new Comparator<DeviceAccountBindInfo>() {
            @Override
            public int compare(DeviceAccountBindInfo o1, DeviceAccountBindInfo o2) {
                return o2.getWeight().compareTo(o1.getWeight()) == 0 ?
                        o2.getRegisterTime().compareTo(o1.getRegisterTime()) : o2.getWeight().compareTo(o1.getWeight());
            }
        });


        // 取排序后的list中的第一个账号绑定信息
        return lst.get(0);

    }


    /**
     * 根据设备id，查找它的匿名映射临时id
     *
     * @param table
     * @param deviceId
     * @return * -------------------------------------------------------------
     * * rk      |      f:q                                            |
     * * ------------------------------------------------------------
     * * dev01   | {tmpId:1001,ft:1374985872833,lt:1374998809889234} |
     * * ------------------------------------------------------------
     */
    public static Tuple2<Long, Long> getDeviceTmpIdFromHbase(Table table, String deviceId) throws IOException {
        Result result = table.get(new Get(Bytes.toBytes(deviceId)));
        if (!result.isEmpty()) {
            byte[] value = result.getValue(Bytes.toBytes("f"), Bytes.toBytes("q"));
            JSONObject jsonObject = JSON.parseObject(new String(value));
            Long tmpId = jsonObject.getLong("tmpId");
            Long firstAccessTime = jsonObject.getLong("ft");

            return Tuple2.of(tmpId, firstAccessTime);

        } else {

            return null;
        }
    }

    /**
     * 新增一个设备和匿名临时id到hbase表
     *
     * @param table
     * @param deviceId
     * @param newTmpId
     * @param firstAccessTime
     */
    public static void addDeviceTmpIdToHbase(Table table, String deviceId, Long newTmpId, Long firstAccessTime) throws IOException {

        JSONObject jsonObject = new JSONObject();
        jsonObject.put("tmpId", newTmpId);
        jsonObject.put("ft", firstAccessTime);

        Put put = new Put(Bytes.toBytes(deviceId));
        put.addColumn(Bytes.toBytes("f"), Bytes.toBytes("q"), Bytes.toBytes(jsonObject.toJSONString()));

        table.put(put);

    }


    /**
     * 向hbase的计数器表 device_tmp_maxid（rowkey "r"，列 f:q），发送递增命令，得到新的临时id
     * ----------------------------------------------------
     * rk      |      f:q                        |
     * ------------------------------------------------------
     * r      |    100000001                    |
     * -------------------------------------------------------
     * 初始化命令：incr 'device_tmp_maxid','r','f:q',100000000
     *
     * @param table
     * @return
     */
    public static Long getNewTmpId(Table table) throws IOException {

        long newTmpId = table.incrementColumnValue(Bytes.toBytes("r"), Bytes.toBytes("f"), Bytes.toBytes("q"), 1);

        return newTmpId;

    }


}
