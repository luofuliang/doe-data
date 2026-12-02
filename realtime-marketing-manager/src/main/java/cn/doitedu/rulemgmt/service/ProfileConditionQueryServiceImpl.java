package cn.doitedu.rulemgmt.service;

import com.alibaba.fastjson.JSONArray;
import com.alibaba.fastjson.JSONObject;
import org.apache.commons.lang3.StringUtils;
import org.apache.http.HttpHost;
import org.elasticsearch.action.search.ClearScrollRequest;
import org.elasticsearch.action.search.SearchRequest;
import org.elasticsearch.action.search.SearchResponse;
import org.elasticsearch.action.search.SearchScrollRequest;
import org.elasticsearch.client.RequestOptions;
import org.elasticsearch.client.RestClient;
import org.elasticsearch.client.RestHighLevelClient;
import org.elasticsearch.client.RestHighLevelClientBuilder;
import org.elasticsearch.core.TimeValue;
import org.elasticsearch.index.query.BoolQueryBuilder;
import org.elasticsearch.index.query.MatchQueryBuilder;
import org.elasticsearch.index.query.QueryBuilders;
import org.elasticsearch.index.query.RangeQueryBuilder;
import org.elasticsearch.search.SearchHit;
import org.elasticsearch.search.builder.SearchSourceBuilder;
import org.roaringbitmap.RoaringBitmap;
import org.springframework.stereotype.Service;

import java.io.IOException;

@Service
public class ProfileConditionQueryServiceImpl implements ProfileConditionQueryService {
    private RestHighLevelClient client;

    // 构造es连接客户端
    public ProfileConditionQueryServiceImpl() {

        client = new RestHighLevelClient(RestClient.builder(new HttpHost("doitedu", 9200, "http")));

    }

    // 接口文档：
    // [{"tagId":"tg01","compareType":"eq","compareValue":"3"},{"tagId":"tg04","compareType":"match",
    // "compareValue":"运动"}]
    @Override
    public RoaringBitmap queryProfileUsers(JSONArray jsonArray) throws IOException {

        // 构造一个组合条件查询参数构建器
        BoolQueryBuilder boolQueryBuilder = QueryBuilders.boolQuery();

        for (int i = 0; i < jsonArray.size(); i++) {
            // {"tagId":"tg01","compareType":"eq","compareValue":"3"}
            JSONObject paramObject = jsonArray.getJSONObject(i);

            String tagId = paramObject.getString("tagId");
            String compareType = paramObject.getString("compareType");
            String compareValue = paramObject.getString("compareValue");

            switch (compareType) {
                case "lt":
                    RangeQueryBuilder lt = QueryBuilders.rangeQuery(tagId).lt(compareValue);
                    if (compareValue.matches("\\d+(.\\d+)?")) {
                        lt = QueryBuilders.rangeQuery(tagId).lt(Float.parseFloat(compareValue));
                    }
                    boolQueryBuilder.must(lt);
                    break;
                case "gt":
                    RangeQueryBuilder gt = QueryBuilders.rangeQuery(tagId).gt(compareValue);
                    if (compareValue.matches("\\d+(.\\d+)?")) {
                        gt = QueryBuilders.rangeQuery(tagId).gt(Float.parseFloat(compareValue));
                    }
                    boolQueryBuilder.must(gt);
                    break;
                case "ge":
                    RangeQueryBuilder gte = QueryBuilders.rangeQuery(tagId).gte(compareValue);
                    if (compareValue.matches("\\d+(.\\d+)?")) {
                        gte = QueryBuilders.rangeQuery(tagId).gte(Float.parseFloat(compareValue));
                    }
                    boolQueryBuilder.must(gte);
                    break;
                case "le":
                    RangeQueryBuilder lte = QueryBuilders.rangeQuery(tagId).lte(compareValue);
                    if (compareValue.matches("\\d+(.\\d+)?")) {
                        lte = QueryBuilders.rangeQuery(tagId).lte(Float.parseFloat(compareValue));
                    }
                    boolQueryBuilder.must(lte);
                    break;
                case "between":
                    String[] fromTo = compareValue.split(",");
                    RangeQueryBuilder btw = QueryBuilders.rangeQuery(tagId).from(fromTo[0], true).to(fromTo[1], true);
                    if (fromTo[0].matches("\\d+(.\\d+)?") && fromTo[1].matches("\\d+(.\\d+)?")) {
                        btw = QueryBuilders.rangeQuery(tagId).from(Float.parseFloat(fromTo[0]), true).to(Float.parseFloat(fromTo[1]), true);
                    }
                    boolQueryBuilder.must(btw);
                    break;
                default:
                    MatchQueryBuilder matchQuery = QueryBuilders.matchQuery(tagId, compareValue);
                    boolQueryBuilder.must(matchQuery);
            }

        }

        // 每次调用新建查询请求，避免并发调用之间共享查询条件
        // 用 scroll 分页拉取全部命中文档，只需要文档 id，关闭 _source 返回
        SearchRequest request = new SearchRequest("doeusers");
        request.scroll(TimeValue.timeValueMinutes(1L));
        request.source(new SearchSourceBuilder().query(boolQueryBuilder).size(1000).fetchSource(false));

        // 用es客户端，向es发出查询请求
        SearchResponse response = client.search(request, RequestOptions.DEFAULT);
        String scrollId = response.getScrollId();

        // 遍历搜索到的每一个结果,并添加到bitmap
        RoaringBitmap bitmap = RoaringBitmap.bitmapOf();
        try {
            SearchHit[] hits = response.getHits().getHits();
            while (hits != null && hits.length > 0) {
                for (SearchHit hit : hits) {
                    bitmap.add(Integer.parseInt(hit.getId()));
                }
                SearchScrollRequest scrollRequest = new SearchScrollRequest(scrollId).scroll(TimeValue.timeValueMinutes(1L));
                response = client.scroll(scrollRequest, RequestOptions.DEFAULT);
                scrollId = response.getScrollId();
                hits = response.getHits().getHits();
            }
        } finally {
            // 拉取结束后清除 scroll 上下文
            if (scrollId != null) {
                ClearScrollRequest clearScrollRequest = new ClearScrollRequest();
                clearScrollRequest.addScrollId(scrollId);
                client.clearScroll(clearScrollRequest, RequestOptions.DEFAULT);
            }
        }

        return bitmap;
    }
}
