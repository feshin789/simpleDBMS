package storage.buffer;

import storage.page.Page;
import java.util.*;

/**
 * LRU（最近最少使用）替换算法实现
 */
public class LRUReplacementStrategy implements ReplacementStrategy {
    private final LinkedHashMap<String, Long> accessOrder = new LinkedHashMap<>();
    private long timestamp = 0;
    
    @Override
    public void onAccess(String pageId) {
        accessOrder.put(pageId, ++timestamp);
    }
    
    @Override
    public void onInsert(String pageId) {
        accessOrder.put(pageId, ++timestamp);
    }
    
    @Override
    public String selectVictim(Map<String, Page> pages) {
        if (accessOrder.isEmpty()) return null;
        
        // 找到最早访问的页面
        String lruPageId = null;
        long oldestTime = Long.MAX_VALUE;
        
        for (Map.Entry<String, Long> entry : accessOrder.entrySet()) {
            if (entry.getValue() < oldestTime) {
                oldestTime = entry.getValue();
                lruPageId = entry.getKey();
            }
        }
        
        return lruPageId;
    }
    
    @Override
    public void onRemove(String pageId) {
        accessOrder.remove(pageId);
    }
    
    @Override
    public String getStrategyName() {
        return "LRU";
    }
}