package storage.buffer;

import storage.page.Page;
import java.util.Map;

/**
 * 缓存替换策略接口
 */
public interface ReplacementStrategy {
    /**
     * 访问页面时调用
     */
    void onAccess(String pageId);
    
    /**
     * 插入新页面时调用
     */
    void onInsert(String pageId);
    
    /**
     * 选择要淘汰的页面
     */
    String selectVictim(Map<String, Page> pages);
    
    /**
     * 移除页面时调用
     */
    void onRemove(String pageId);
    
    /**
     * 获取策略名称
     */
    String getStrategyName();
}