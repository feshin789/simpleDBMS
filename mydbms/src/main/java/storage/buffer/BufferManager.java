package storage.buffer;

import storage.page.Page;
import java.util.HashMap;
import java.util.Map;

/**
 * 扩展的缓冲池管理器：支持多种替换策略
 */
public class BufferManager {
    private final int capacity;
    private final Map<String, Page> pages;
    private final ReplacementStrategy strategy;
    private long hits = 0;
    private long misses = 0;
    private long evictions = 0;
    private boolean enableLogging = true;

    public BufferManager(int capacity, ReplacementStrategy strategy) {
        this.capacity = Math.max(8, capacity);
        this.pages = new HashMap<>();
        this.strategy = strategy;
    }

    // 保持向后兼容的构造函数（默认LRU）
    public BufferManager(int capacity) {
        this(capacity, new LRUReplacementStrategy());
    }

    public synchronized Page get(String pageId) {
        Page page = pages.get(pageId);
        if (page == null) {
            misses++;
            if (enableLogging) {
                System.out.println("[Buffer-" + strategy.getStrategyName() + "] MISS page=" + pageId);
            }
        } else {
            hits++;
            strategy.onAccess(pageId);
            if (enableLogging) {
                System.out.println("[Buffer-" + strategy.getStrategyName() + "] HIT page=" + pageId);
            }
        }
        return page;
    }

    public synchronized void put(Page page) {
        String pageId = page.getPageId();
        
        if (pages.containsKey(pageId)) {
            pages.put(pageId, page);
            strategy.onAccess(pageId);
            return;
        }
        
        // 检查是否需要淘汰
        if (pages.size() >= capacity) {
            String victimId = strategy.selectVictim(pages);
            if (victimId != null) {
                pages.remove(victimId);
                strategy.onRemove(victimId);
                evictions++;
                if (enableLogging) {
                    System.out.println("[Buffer-" + strategy.getStrategyName() + "] EVICT page=" + victimId);
                }
            }
        }
        
        pages.put(pageId, page);
        strategy.onInsert(pageId);
        if (enableLogging) {
            System.out.println("[Buffer-" + strategy.getStrategyName() + "] PUT page=" + pageId);
        }
    }

    public synchronized void evictAll() {
        int count = pages.size();
        pages.clear();
        if (enableLogging) {
            System.out.println("[Buffer] EVICT_ALL " + count + " pages");
        }
    }

    public synchronized void flushPage(String pageId) {
        Page page = pages.get(pageId);
        if (page != null) {
            // 在实际实现中，这里应该将页写回磁盘
            if (enableLogging) {
                System.out.println("[Buffer] FLUSH page=" + pageId);
            }
        }
    }

    public synchronized void flushAll() {
        for (String pageId : pages.keySet()) {
            flushPage(pageId);
        }
        if (enableLogging) {
            System.out.println("[Buffer] FLUSH_ALL " + pages.size() + " pages");
        }
    }

    public synchronized long getHits() { return hits; }
    public synchronized long getMisses() { return misses; }
    public synchronized long getEvictions() { return evictions; }
    public synchronized double getHitRate() {
        long total = hits + misses;
        return total == 0 ? 0.0 : (double) hits / total;
    }
    public synchronized void setLogging(boolean enable) { this.enableLogging = enable; }
    
    public synchronized void printStats() {
        System.out.println("[Buffer-" + strategy.getStrategyName() + "] Stats - Hits: " + hits + 
                          ", Misses: " + misses + ", Evictions: " + evictions + 
                          ", Hit Rate: " + String.format("%.2f%%", getHitRate() * 100));
    }
}


