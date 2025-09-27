package storage.buffer;

import storage.page.Page;
import java.util.*;

/**
 * Clock（时钟）替换算法实现
 */
public class ClockReplacementStrategy implements ReplacementStrategy {
    private final Map<String, Boolean> referenceBits = new HashMap<>();
    private final List<String> clockList = new ArrayList<>();
    private int clockHand = 0;
    
    @Override
    public void onAccess(String pageId) {
        referenceBits.put(pageId, true);
    }
    
    @Override
    public void onInsert(String pageId) {
        clockList.add(pageId);
        referenceBits.put(pageId, true);
    }
    
    @Override
    public String selectVictim(Map<String, Page> pages) {
        if (clockList.isEmpty()) return null;
        
        while (true) {
            String pageId = clockList.get(clockHand);
            
            if (!referenceBits.getOrDefault(pageId, false)) {
                return pageId;
            }
            
            referenceBits.put(pageId, false);
            clockHand = (clockHand + 1) % clockList.size();
        }
    }
    
    @Override
    public void onRemove(String pageId) {
        int index = clockList.indexOf(pageId);
        if (index != -1) {
            clockList.remove(index);
            if (clockHand >= clockList.size() && !clockList.isEmpty()) {
                clockHand = 0;
            }
        }
        referenceBits.remove(pageId);
    }
    
    @Override
    public String getStrategyName() {
        return "Clock";
    }
}