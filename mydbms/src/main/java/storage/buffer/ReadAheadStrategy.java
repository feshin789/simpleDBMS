package storage.buffer;

import java.util.List;

/**
 * 预读策略接口
 */
public interface ReadAheadStrategy {
    /**
     * 根据当前访问的页面，预测需要预读的页面列表
     * @param currentPageId 当前访问的页面ID
     * @param maxPages 最大预读页面数
     * @return 需要预读的页面ID列表
     */
    List<String> predictPages(String currentPageId, int maxPages);
    
    /**
     * 记录页面访问模式
     */
    void recordAccess(String pageId);
    
    /**
     * 获取策略名称
     */
    String getStrategyName();
}